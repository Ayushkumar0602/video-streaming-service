# Stage 5: HTTP API (`tus` v1.0.0, REST, `202`/`206` Streaming) & Server CLI Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the `stream-api` HTTP crate (`axum 0.8` + `tower-http`) and `stream-server` runnable binary (`--config`, `--mode all|api|worker`) exposing strict `tus` v1.0.0 uploads, video management CRUD, `202` readiness checks, `?profiles=` filtering, `public_base_url` manifest rewriting, and `206 Partial Content` byte-range segment streaming.

**Architecture:** `stream-api` builds a stateless `axum::Router` holding `AppState` composed entirely of `stream-core` trait objects (`Arc<dyn StorageBackend>`, `Arc<dyn MetadataStore>`, `Arc<dyn JobQueue>`, `Arc<dyn AuthPolicy>`, `Arc<CancellationRegistry>`). Every HTTP route passes through `AuthPolicy` middleware (`AllowAllAuthPolicy` in MVP) so future multi-tenant API keys and signed URLs drop in without touching handlers.

**Tech Stack:** Rust 2021, `axum` (`0.8`), `tower-http` (`cors`, `trace`, `services`), `tokio`, `tokio-util` (`ReaderStream`, `StreamReader`), `clap` (`4`), `tracing-subscriber`, `stream-core`.

**Spec:** [2026-11-28-video-streaming-service-design.md](../../superpowers/specs/2026-11-28-video-streaming-service-design.md)

## Global Constraints
- `tus` v1.0.0 responses MUST include `Tus-Resumable: 1.0.0`, and invalid client versions MUST return `412 Precondition Failed` with `Tus-Version: 1.0.0`.
- `PATCH /v1/uploads/{id}` MUST require `Content-Type: application/offset+octet-stream` (`415` otherwise) and exact `Upload-Offset` (`409` with current `Upload-Offset` header otherwise).
- Uploads exceeding `server.max_upload_bytes` MUST return `413 Payload Too Large` (both at creation via `Upload-Length` and mid-stream if body exceeds remaining length).
- `GET /streams/{id}/master.m3u8` and `manifest.mpd` MUST return `202 Accepted` (`Retry-After: 2` + JSON status) when `status` is `Uploading`/`Queued`/`Processing`, `404` when `Deleted`/missing, and `422`/`500` details when `Failed`.
- Media segments (`.m4s`, `init.mp4`) MUST include `Accept-Ranges: bytes`, support `206 Partial Content`, and emit `Cache-Control: public, max-age=31536000, immutable`; manifests (`.m3u8`, `.mpd`) emit `Cache-Control: public, max-age=60`.

## Review Focus
- **Manifest filtering edge case (`?profiles=360p,1080p` on a 720p video, or `?profiles=4k`):** Filtering `master.m3u8` must match exact profile names (`v_360p/`, `v_720p/`), preserve `#EXTM3U`, `#EXT-X-VERSION`, `#EXT-X-INDEPENDENT-SEGMENTS`, `#EXT-X-MEDIA` audio lines, and return **`400 Bad Request`** with available profiles if zero requested profiles match.
- **Direct-CDN `public_base_url` rewriting in `master.m3u8` & `manifest.mpd`:** Rewriting must turn relative `v_720p/playlist.m3u8` and `a_default/playlist.m3u8` (inside `URI="..."`) into `{public_base_url}/videos/{id}/cmaf/...` without breaking quoted `#EXT-X-MEDIA` attributes.
- **Invalid `Range` header (`Range: bytes=99999999-`):** Must return `416 Range Not Satisfiable` with `Content-Range: bytes */{total_size}` rather than `500` or empty `200`.
- **Path traversal on `/streams/{id}/*path`:** Must normalize and reject `..` / `\` before calling `StorageBackend`.
- **`Content-Type` MIME mapping:** `.m3u8` → `application/vnd.apple.mpegurl`, `.mpd` → `application/dash+xml`, `.m4s` → `video/iso.segment`, `.mp4` → `video/mp4`, `.jpg` → `image/jpeg`.

---

### Task 1: Manifest Rewriter (`?profiles=` Filter & `public_base_url` URI Rewriter) & Range Parser

**Files:**
- Modify: `Cargo.toml` (add `crates/stream-api` member + `axum`, `tower-http`, `clap`)
- Create: `crates/stream-api/Cargo.toml`
- Create: `crates/stream-api/src/lib.rs`
- Create: `crates/stream-api/src/manifest.rs`
- Create: `crates/stream-api/src/range.rs`
- Create: `crates/stream-api/tests/manifest_range_tests.rs`

**Interfaces:**
- Produces:
  - `pub fn filter_and_rewrite_m3u8(raw: &str, profiles_filter: Option<&[String]>, public_base_url: Option<&str>, video_id: &str) -> CoreResult<String>`
  - `pub fn rewrite_mpd_base_url(raw: &str, public_base_url: Option<&str>, video_id: &str) -> String`
  - `pub fn parse_http_range(header: &str, total_size: u64) -> Result<(u64, u64), RangeError>`

- [ ] **Step 1: Write failing manifest & range unit tests in `crates/stream-api/tests/manifest_range_tests.rs`**

```rust
#[test]
fn filter_and_rewrite_m3u8_keeps_audio_filters_variants_and_rewrites_cdn_urls() {
    let raw = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Default\",URI=\"a_default/playlist.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=4800000,RESOLUTION=1920x1080\nv_1080p/playlist.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=640x360\nv_360p/playlist.m3u8\n";
    let out = filter_and_rewrite_m3u8(raw, Some(&["360p".into()]), Some("https://cdn.example.com"), "vid_1").unwrap();
    assert!(!out.contains("v_1080p"));
    assert!(out.contains("https://cdn.example.com/videos/vid_1/cmaf/v_360p/playlist.m3u8"));
    assert!(out.contains("URI=\"https://cdn.example.com/videos/vid_1/cmaf/a_default/playlist.m3u8\""));
}

#[test]
fn filter_m3u8_returns_validation_error_when_zero_profiles_match() {
    let raw = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n";
    assert!(filter_and_rewrite_m3u8(raw, Some(&["1080p".into()]), None, "vid_1").is_err());
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-api`
Expected: FAIL

- [ ] **Step 3: Implement `manifest.rs` and `range.rs`**
  - Parse `#EXT-X-STREAM-INF` paired with its next URI line (`v_<name>/playlist.m3u8`), keep global headers & `#EXT-X-MEDIA` lines, rewrite relative paths + `URI="..."` when `public_base_url` is `Some`, and inject `<BaseURL>{public_base_url}/videos/{id}/cmaf/</BaseURL>` into `<MPD ...>` when rewriting DASH.
  - Handle `bytes=start-end`, `bytes=start-`, and suffix `bytes=-suffix_len` cleanly in `parse_http_range`.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-api`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/stream-api
git commit -m "feat(api): add HLS/DASH manifest filter+rewriter and HTTP range parser"
```

---

### Task 2: `tus` v1.0.0 Upload Routes & Video CRUD Handlers

**Files:**
- Create: `crates/stream-api/src/error.rs`
- Create: `crates/stream-api/src/routes/mod.rs`
- Create: `crates/stream-api/src/routes/uploads.rs`
- Create: `crates/stream-api/src/routes/videos.rs`
- Create: `crates/stream-api/src/routes/health.rs`
- Create: `crates/stream-api/tests/upload_and_crud_tests.rs`

**Interfaces:**
- Consumes: `stream_core::{AppConfig, StorageBackend, MetadataStore, JobQueue, AuthPolicy, CoreError}`
- Produces:
  - `pub struct AppState`
  - Handlers for `GET /healthz`, `OPTIONS /v1/videos` & `OPTIONS /v1/uploads/{id}`, `POST /v1/videos`, `HEAD /v1/uploads/{id}`, `PATCH /v1/uploads/{id}`, `PUT /v1/uploads/{id}`, `GET /v1/videos`, `GET /v1/videos/{id}`, `DELETE /v1/videos/{id}`

- [ ] **Step 1: Write failing API tests (using `axum::body::Body` + `tower::ServiceExt::oneshot`) in `crates/stream-api/tests/upload_and_crud_tests.rs`**

```rust
#[tokio::test]
async fn tus_creation_offset_conflict_and_completion_enqueues_job() {
    let app = test_router().await;
    // Missing Tus-Resumable on PATCH -> 412
    // Create video via POST /v1/videos with Upload-Length: 11
    // HEAD /v1/uploads/{id} -> Upload-Offset: 0
    // PATCH with wrong offset -> 409 Conflict with Upload-Offset: 0
    // PATCH with wrong Content-Type -> 415
    // PATCH 0..6 then 6..11 -> 204; GET /v1/videos/{id} shows status == "queued"
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-api upload_and_crud`
Expected: FAIL

- [ ] **Step 3: Implement upload, CRUD, and health handlers**
  - Support both `POST /v1/videos` JSON (`{ title, filename, webhook_url }`) with optional `Upload-Length` header (and `Upload-Metadata` base64 fallback for `tus-js-client`!).
  - On `PATCH`, stream Axum `Body` via `tokio_util::io::StreamReader` directly into `StorageBackend::append_upload_chunk`, enforce `bytes_received + chunk <= upload_length`, update `MetadataStore`, and once `bytes_received == upload_length`, call `finalize_upload`, transition `Queued`, and `JobQueue::enqueue`.
  - On `DELETE /v1/videos/{id}`, cancel via `CancellationRegistry`, mark `Deleted`, and `delete_prefix(&StorageKeys::video_root(&id))`.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-api`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-api
git commit -m "feat(api): implement tus v1.0.0 uploads, video CRUD, and active cancellation"
```

---

### Task 3: Stream Delivery Routes (`202`/`200`/`206`) & `stream-server` Binary

**Files:**
- Create: `crates/stream-api/src/routes/streams.rs`
- Modify: `crates/stream-api/src/lib.rs`
- Modify: `Cargo.toml` (add `crates/stream-server` member)
- Create: `crates/stream-server/Cargo.toml`
- Create: `crates/stream-server/src/main.rs`
- Create: `crates/stream-api/tests/stream_delivery_tests.rs`

**Interfaces:**
- Produces:
  - `pub fn build_router(state: AppState, web_dir: Option<PathBuf>) -> axum::Router`
  - `stream-server` CLI: `--config <PATH>`, `--mode <all|api|worker>`

- [ ] **Step 1: Write failing stream delivery tests in `crates/stream-api/tests/stream_delivery_tests.rs`**

```rust
#[tokio::test]
async fn master_m3u8_returns_202_while_processing_and_206_range_for_m4s_when_ready() {
    // 1. Seed video in Processing(40%) -> GET /streams/{id}/master.m3u8 -> 202 Accepted JSON with progress_pct: 40
    // 2. Seed video Ready (has_dash = false) -> GET /streams/{id}/manifest.mpd -> 404 dash_not_available
    // 3. Seed video Ready with cmaf/v_360p/seg_00001.m4s -> GET with Range: bytes=0-3 -> 206 Partial Content, Content-Range, immutable Cache-Control
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-api stream_delivery`
Expected: FAIL

- [ ] **Step 3: Implement `streams.rs`, `build_router`, and `stream-server/src/main.rs`**
  - `build_router` mounts `/healthz`, `/v1/*`, `/streams/*`, CORS (`CorsLayer::permissive()` or configured origins, exposing `Tus-Resumable`, `Upload-Offset`, `Upload-Length`, `Location`, `Content-Range`), and optional `ServeDir` fallback for `web/` when `web/` exists.
  - `stream-server` parses CLI with `clap`, loads + validates `AppConfig`, initializes `tracing`, connects `SqliteMetadataStore`, `OpenDalStorage`, detects `MediaCapabilities`, and starts `axum::serve` and/or `PipelineOrchestrator::run_worker_loop` with graceful `Ctrl-C`/`SIGTERM` shutdown.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test --workspace`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/stream-api crates/stream-server
git commit -m "feat(server): add stream delivery routes and stream-server binary entrypoint"
```
