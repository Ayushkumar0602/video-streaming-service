# Stage 7: YouTube-Grade ABR Startup, Sliding Buffer, HTTP 304 Caching, Watch Route & Diagnostics Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` or `superpowers:executing-plans` to implement this plan task-by-task.

**Goal:** Fix the blurry initial ABR startup, eager full-video pre-buffering, raw `.m3u8` browser-open UX, in-video quality HUD/switching, and add full frontend + backend structured ABR/network logging following SOLID/LLD principles.

**Architecture:**
1. **`stream-core` (DIP):** Add `DiagnosticLogEntry`, `DiagnosticsLogStore` trait, and `NoopDiagnosticsLogStore` so `stream-api` exposes `GET /v1/diagnostics/logs` without coupling to `tracing_subscriber`.
2. **`stream-api` + `stream-server`:** Add `ETag` + `If-None-Match` (`304 Not Modified`) + `Vary: Origin` + VOD manifest cache tuning in `streams.rs`, add `GET /watch/{id}` redirecting to `/?video={id}`, add `tracing` request/segment diagnostics, and wire a bounded `RingDiagnosticsLogStore` `tracing` layer in `stream-server`.
3. **`web/` Dashboard & Player:** Persist measured bandwidth in `localStorage` (5 Mbps initial default) so ABR starts crisp instead of 360p; configure YouTube-style tight sliding forward buffer (`maxBufferLength: 18s`, `maxMaxBufferLength: 30s`, `backBufferLength: 30s`); add in-video quality HUD + `Auto (720p)`/manual rung pill bar; add `Copy Watch Link` (`/?video={id}` or `/watch/{id}`), URL query auto-load, and arbitrary `.m3u8`/`.mpd` URL tester; add categorized ABR/Network/Server Log viewer + Export JSON.

---

### Task 1: `DiagnosticsLogStore` Trait (`stream-core`) & `RingDiagnosticsLogStore` (`stream-server`)
- **Files:** `crates/stream-core/src/{ports.rs,lib.rs}`, `crates/stream-server/src/{diagnostics.rs,lib.rs}`
- **Tests:** Unit tests verifying bounded ring eviction (oldest dropped at capacity), `NoopDiagnosticsLogStore`, and `tracing` layer capture.

### Task 2: HTTP `ETag`/`304` Caching, Segment Request Logging, `GET /watch/{id}` & `GET /v1/diagnostics/logs` (`stream-api`)
- **Files:** `crates/stream-api/src/{lib.rs,state.rs,routes/mod.rs,routes/streams.rs,routes/health.rs}`, `crates/stream-api/tests/{stream_delivery_tests.rs,upload_and_crud_tests.rs}`
- **Tests:**
  - `GET /streams/{id}/master.m3u8` and `seg_00001.m4s` emit `ETag` + `Vary: Origin`, and repeat requests with `If-None-Match: <etag>` return `304 Not Modified` with empty body.
  - `GET /watch/{id}` returns `302`/`307` `Location: /?video={id}` (and `400` on traversal `id`).
  - `GET /v1/diagnostics/logs?limit=50` returns recent entries from `AppState.diagnostics_logs` and respects `AuthPolicy`.

### Task 3: YouTube-Grade Player, In-Video Quality HUD, Quality Pills, Watch URL & ABR/Server Log Viewer (`web/`)
- **Files:** `web/index.html`, `web/styles.css`, `web/app.js`
- **Verification:** `node --check web/app.js`, `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `cargo test -p stream-server --test e2e_pipeline -- --ignored`, rebuild `--release` locally & redeploy to EC2 (`ec2-54-163-233-241.compute-1.amazonaws.com`).
