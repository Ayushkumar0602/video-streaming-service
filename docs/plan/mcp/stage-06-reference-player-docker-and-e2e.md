# Stage 6: Decoupled Web Studio/Player, Docker & End-to-End Verification Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver the decoupled reference `web/` studio & ABR player, production multi-arch `Dockerfile` + `docker-compose.yml` + `stream.example.toml`, developer `README.md`, and an automated End-to-End verification suite running real upload → FFmpeg transcode → CMAF packaging → HLS/DASH playback validation.

**Architecture:** `web/` is a zero-build static HTML/CSS/ES-module client consuming only the public `/v1/*` and `/streams/*` HTTP endpoints (proving any developer can replace or host it separately). Docker images bundle `stream-server`, `ffmpeg`, and `shaka-packager` cleanly for reproducible macOS/Linux local execution and single-VM deployment.

**Tech Stack:** Vanilla HTML/JS + `hls.js` + `shaka-player` + `tus` chunked upload client in JS, Docker multi-stage (`rust:1-bookworm` + `debian:bookworm-slim` + `ffmpeg` + `google/shaka-packager`), `stream-server` E2E test harness.

**Spec:** [2026-11-28-video-streaming-service-design.md](../../superpowers/specs/2026-11-28-video-streaming-service-design.md)

## Global Constraints
- `web/` MUST contain zero Rust bindings or direct filesystem reads—it communicates exclusively over `fetch` / `tus` HTTP APIs.
- `Dockerfile` MUST support both `linux/amd64` and `linux/arm64` (copying `packager` from `google/shaka-packager` multi-arch image + installing `ffmpeg`).
- `stream.example.toml` MUST document every config key cleanly so any open-source developer can configure local vs S3/R2 storage and run in under 2 minutes.
- End-to-end verification MUST exercise real `ffmpeg` + `packager` (when present on host or inside Docker) on synthetic test video, verifying `.m3u8`, `.mpd`, `init.mp4`, `.m4s` validity with `ffprobe`.

## Review Focus
- **Uploading while player tries to stream immediately:** The reference UI must handle `202 Accepted` on `master.m3u8` gracefully—displaying live `progress_pct` and automatically initializing `hls.js` / `shaka-player` the moment `status == "ready"`.
- **Browser `tus` upload CORS preflight (`OPTIONS`):** Exposed headers (`Tus-Resumable`, `Upload-Offset`, `Upload-Length`, `Location`) must allow cross-origin web apps hosted on a different port (e.g. `localhost:5173` talking to `localhost:8080`).
- **Quality switcher & HLS vs DASH toggle in player:** Reference player must expose resolution levels parsed from `hls.js` / `shaka-player` plus an HLS (`master.m3u8`) vs DASH (`manifest.mpd`) toggle (disabling DASH gracefully if the server ran in FFmpeg-only fallback mode).
- **Empty/corrupt upload UX:** If a user uploads a non-video file, UI must surface the `failed` state + `error_message` clearly instead of spinning forever.
- **Docker volume permissions & graceful shutdown:** Container runs as non-root user owning `/data` and forwards `SIGTERM` cleanly so active SQLite leases and temp files clean up.

---

### Task 1: `stream.example.toml`, Multi-Arch `Dockerfile`, `docker-compose.yml` & Root `README.md`

**Files:**
- Create: `stream.example.toml`
- Create: `Dockerfile`
- Create: `docker-compose.yml`
- Create: `README.md`

**Interfaces:**
- Consumes: `AppConfig` schema from `stream-core`, `stream-server` CLI (`--config`, `--mode`)
- Produces: Reproducible single-command local/VM container deployment (`docker compose up --build`)

- [ ] **Step 1: Author `stream.example.toml` matching `AppConfig` verbatim**

- [ ] **Step 2: Author multi-arch `Dockerfile` and `docker-compose.yml`**
  - Builder stage: `rust:1-bookworm` building `cargo build --release -p stream-server`.
  - Runtime stage: `debian:bookworm-slim` installing `ffmpeg`, `ca-certificates`, copying `packager` binary from `google/shaka-packager:v3.9.3` (or configurable build arg), copying `stream-server` + `web/`, creating non-root `stream` user, exposing `8080`, mounting `/data`.

- [ ] **Step 3: Author root `README.md`**
  - Quickstart (Docker Compose + native macOS/Linux `brew install rust ffmpeg`), `curl` / `tus` API examples, configuration guide (LocalFS vs S3/R2/MinIO), and links to `/docs/`.

- [ ] **Step 4: Validate config parsing against `stream.example.toml` via test**

Run: `cargo test -p stream-core` (with a test loading `../../stream.example.toml`)
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add stream.example.toml Dockerfile docker-compose.yml README.md
git commit -m "chore: add stream.example.toml, multi-arch Dockerfile, Compose, and README"
```

---

### Task 2: Decoupled Reference Web Studio & ABR Player (`web/`)

**Files:**
- Create: `web/index.html`
- Create: `web/styles.css`
- Create: `web/app.js`

**Interfaces:**
- Consumes HTTP endpoints only: `GET /healthz`, `POST /v1/videos`, `HEAD/PATCH /v1/uploads/{id}`, `GET /v1/videos`, `GET /v1/videos/{id}`, `DELETE /v1/videos/{id}`, `GET /streams/{id}/master.m3u8`, `GET /streams/{id}/manifest.mpd`
- Produces: Standalone static UI served optionally by `stream-server` at `/` or hosted independently on any static web server

- [ ] **Step 1: Build `web/index.html` + `web/styles.css`**
  - Clean dark studio layout: Upload dropzone (with chunked resumable upload progress bar + pause/resume button), Video Library grid (status badges, thumbnails, delete button), and ABR Player panel (`<video>` + HLS/DASH switcher + live quality selector + network/buffer stats readout).

- [ ] **Step 2: Implement `web/app.js`**
  - Implement resumable `tus` v1.0.0 chunk uploader (`8 MiB` chunks via `POST` + `PATCH` with `Tus-Resumable: 1.0.0` and `HEAD` offset recovery on retry).
  - Poll `GET /v1/videos/{id}` (and handle `202` on `master.m3u8`) updating progress bar until `ready`, then attach `hls.js` (or native Safari HLS) / `shaka-player` for DASH.

- [ ] **Step 3: Verify static assets load and CORS works**
  - Verify `stream-server` serves `/` cleanly when `web/` is present and verify `OPTIONS` preflight headers in `stream-api` tests.

- [ ] **Step 4: Commit**

```bash
git add web/
git commit -m "feat(web): add decoupled reference studio UI with tus chunked upload and HLS/DASH player"
```

---

### Task 3: Full End-to-End Integration Test Suite (`e2e_pipeline.rs`)

**Files:**
- Create: `crates/stream-server/tests/e2e_pipeline.rs`

**Interfaces:**
- Consumes: `stream-server` app assembly (`stream-core`, `stream-storage`, `stream-metadata`, `stream-queue`, `stream-media`, `stream-worker`, `stream-api`) + `ffmpeg` / `ffprobe` / optional `packager`

- [ ] **Step 1: Write E2E integration test in `crates/stream-server/tests/e2e_pipeline.rs`**

```rust
#[tokio::test]
#[ignore = "requires ffmpeg on PATH (run in CI/Docker or locally with ffmpeg installed)"]
async fn e2e_tus_upload_transcode_cmaf_range_stream_and_delete() {
    // 1. Generate synthetic 4-second 1280x720 30fps video + 440Hz sine audio using ffmpeg testsrc2
    // 2. Boot test server on ephemeral 127.0.0.1:0 with temp LocalFS + SQLite
    // 3. Create video via POST /v1/videos (Upload-Length), upload in 2 PATCH chunks
    // 4. Verify GET /streams/{id}/master.m3u8 returns 202 before ready, then poll until ready
    // 5. Verify GET /streams/{id}/master.m3u8 returns 200 with 720p, 480p, 360p (no 1080p upscale!)
    // 6. Verify ?profiles=360p filters to 360p only
    // 7. Fetch init.mp4 + seg_00001.m4s via HTTP 206 Partial Content Range request
    // 8. Validate generated init.mp4 + seg_00001.m4s with ffprobe
    // 9. DELETE /v1/videos/{id} and assert 404 on subsequent manifest fetch + files removed
}
```

- [ ] **Step 2: Run full workspace unit/integration tests and E2E test (inside Docker or local toolchain)**

Run: `cargo test --workspace` and `cargo test -p stream-server --test e2e_pipeline -- --ignored`
Expected: PASS (all unit, integration, and real FFmpeg/CMAF E2E assertions green)

- [ ] **Step 3: Commit**

```bash
git add crates/stream-server/tests/e2e_pipeline.rs
git commit -m "test(e2e): add full upload-to-CMAF-playback integration test"
```
