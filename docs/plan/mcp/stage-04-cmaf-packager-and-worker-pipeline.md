# Stage 4: CMAF Packager, Webhooks & Worker Orchestrator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement CMAF packaging (`ShakaPackager` + `FfmpegHlsFallbackPackager`), HMAC-signed HTTP webhook delivery (`HttpWebhookNotifier`), and the resilient `PipelineOrchestrator` worker loop tying storage, metadata, queue leases, transcoding, packaging, and cleanup together.

**Architecture:** `ShakaPackager` and `FfmpegHlsFallbackPackager` both implement `Packager` (Liskov Substitution), consuming normalized intermediate MP4s from Stage 3. `PipelineOrchestrator` runs inside `stream-worker` (or embedded in `stream-server --mode all`), holding a `CancellationToken` registry so `DELETE /v1/videos/{id}` kills active subprocesses and blocks late commits.

**Tech Stack:** Rust 2021, `tokio`, `tokio-util` (`CancellationToken`, `TaskTracker`), `reqwest` (`0.13`), `hmac` + `sha2` + `hex`, `tracing`, `stream-core`, `stream-media`.

**Spec:** [2026-11-28-video-streaming-service-design.md](../../superpowers/specs/2026-11-28-video-streaming-service-design.md)

## Global Constraints
- `ShakaPackager` MUST emit unified CMAF (`init.mp4`, `.m4s`, `master.m3u8`, `manifest.mpd`) using **relative URIs** only so outputs remain portable across localhost and CDNs.
- `FfmpegHlsFallbackPackager` MUST emit valid HLS v7+ `fMP4` (`master.m3u8` + `v_{rung}/playlist.m3u8` / `init.mp4` + `.m4s`) with `has_dash = false`.
- Every local scratch directory (`{raw_staging_dir}/{job_id}/`) MUST be removed on success, failure, OR cancellation via an RAII `TempDirGuard`.
- If `MetadataStore::get_video(id)` returns `Deleted` before committing packaged outputs, the worker MUST abort upload/commit and clean up any partially uploaded `cmaf/` prefix.
- Webhook failures MUST NOT revert a `ready` video back to `failed`; webhooks run best-effort with 3 bounded retries and exponential backoff (`1s`, `3s`, `9s`).

## Review Focus
- **Worker lease expiry on long 4K/CPU transcodes:** A 30-minute video on CPU would outlive a fixed 60s lease unless a background **heartbeat task** renews `JobQueue::heartbeat(job_id)` every `lease_secs / 3` until completion/cancellation.
- **Unresponsive or slow webhook endpoint:** Webhook server hanging must never block the worker slot; enforce `timeout_secs` on `reqwest::Client` and spawn or bound webhook delivery cleanly after marking `Ready`/`Failed`.
- **Audio-less video in Shaka Packager:** Passing an audio stream descriptor when `include_audio = false` fails Shaka Packager; `build_shaka_args` MUST omit the audio input descriptor cleanly.
- **Partial `StorageBackend` upload failure mid-CMAF commit:** If uploading segment #42 fails, clean up `videos/{id}/cmaf/` prefix and mark job retryable (`fail(..., retry_after)`).
- **Idempotent re-run on retry:** If a job retries after transient failure, clear any stale `{raw_staging_dir}/{job_id}` and overwrite/clean partial `cmaf/` artifacts deterministically.

---

### Task 1: `ShakaPackager` & `FfmpegHlsFallbackPackager`

**Files:**
- Create: `crates/stream-media/src/packager.rs`
- Modify: `crates/stream-media/src/lib.rs`
- Create: `crates/stream-media/tests/packager_tests.rs`

**Interfaces:**
- Consumes: `stream_core::{Packager, PackageRequest, PackageArtifacts, EncodedTrack, CoreError, CoreResult}`
- Produces:
  - `pub struct ShakaPackager` (`impl Packager`) + `pub fn build_shaka_args(req: &PackageRequest, out_dir: &Path) -> Vec<String>`
  - `pub struct FfmpegHlsFallbackPackager` (`impl Packager`) + `pub fn build_ffmpeg_packager_args(...) -> Vec<String>`

- [ ] **Step 1: Write failing command-builder tests in `crates/stream-media/tests/packager_tests.rs`**

```rust
#[test]
fn shaka_args_emit_cmaf_hls_and_dash_and_omit_audio_when_absent() {
    let req = test_package_request(false);
    let args = build_shaka_args(&req, Path::new("/tmp/out"));
    let joined = args.join(" ");
    assert!(joined.contains("--hls_master_playlist_output"));
    assert!(joined.contains("--mpd_output"));
    assert!(joined.contains("--segment_duration 6"));
    assert!(!joined.contains("stream=audio"));
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-media packager`
Expected: FAIL

- [ ] **Step 3: Implement `packager.rs`**
  - `ShakaPackager`: invokes `packager` with per-rung descriptors `in={path},stream=video,init_segment={out}/v_{name}/init.mp4,segment_template={out}/v_{name}/seg_$Number%05d$.m4s,playlist_name=v_{name}/playlist.m3u8,iframe_playlist_name=v_{name}/iframe.m3u8` + optional audio descriptor `in={audio},stream=audio,init_segment={out}/a_default/init.mp4,segment_template={out}/a_default/seg_$Number%05d$.m4s,playlist_name=a_default/playlist.m3u8,hls_group_id=audio,hls_name=Default` + `--fragment_duration` / `--segment_duration` / `--hls_playlist_type VOD`.
  - `FfmpegHlsFallbackPackager`: muxes each video intermediate with optional audio via `-c copy -f hls -hls_segment_type fmp4 -hls_playlist_type vod -hls_flags independent_segments -hls_fmp4_init_filename init.mp4 -master_pl_name master.m3u8` and returns `has_dash = false`.
  - Race subprocess against `cancel.cancelled()` and collect all generated files recursively into `PackageArtifacts { output_dir, files, has_dash }`.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-media`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-media
git commit -m "feat(media): implement ShakaPackager and FFmpeg fMP4 HLS fallback packager"
```

---

### Task 2: `HttpWebhookNotifier` (HMAC-SHA256 Signing & Bounded Retries)

**Files:**
- Modify: `Cargo.toml` (add `crates/stream-worker` member + `reqwest`, `hmac`, `sha2`, `hex`)
- Create: `crates/stream-worker/Cargo.toml`
- Create: `crates/stream-worker/src/lib.rs`
- Create: `crates/stream-worker/src/webhook.rs`
- Create: `crates/stream-worker/tests/webhook_tests.rs`

**Interfaces:**
- Consumes: `stream_core::{WebhookNotifier, WebhookEvent, WebhookConfig, CoreResult}`
- Produces: `pub struct HttpWebhookNotifier` with `pub fn sign_payload(secret: &str, body: &[u8]) -> String`

- [ ] **Step 1: Write failing HMAC & retry test (against local `tokio::net::TcpListener` mock server) in `crates/stream-worker/tests/webhook_tests.rs`**

```rust
#[tokio::test]
async fn webhook_notifier_retries_500_and_sends_valid_hmac_signature() {
    let (addr, mut rx, _handle) = spawn_mock_webhook_server(2).await; // fail first 2, 200 on 3rd
    let notifier = HttpWebhookNotifier::new(WebhookConfig {
        url: Some(format!("http://{addr}/hook")),
        secret: Some("topsecret".into()),
        timeout_secs: 2,
        max_retries: 3,
    });
    notifier.notify(WebhookEvent::ready("vid_1", None)).await.unwrap();
    let req = rx.recv().await.unwrap();
    assert_eq!(req.attempts, 3);
    assert!(req.signature.starts_with("sha256="));
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-worker webhook`
Expected: FAIL

- [ ] **Step 3: Implement `webhook.rs`**
  - Target URL = `event.override_url.or(cfg.url)`; if `None`, return `Ok(())` immediately.
  - Serialize `WebhookEvent` JSON, compute `sha256=<hex>` using `hmac::Hmac<sha2::Sha256>` when `secret` is set, send `X-Stream-Signature` header, retry network errors & `5xx`/`429` up to `max_retries` with backoff.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-worker`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/stream-worker
git commit -m "feat(worker): add HttpWebhookNotifier with HMAC-SHA256 signing and retries"
```

---

### Task 3: `PipelineOrchestrator` & Worker Loop (Heartbeats, Cancellation & Cleanup)

**Files:**
- Create: `crates/stream-worker/src/orchestrator.rs`
- Create: `crates/stream-worker/src/cancellation.rs`
- Modify: `crates/stream-worker/src/lib.rs`
- Create: `crates/stream-worker/tests/orchestrator_tests.rs`

**Interfaces:**
- Consumes: `Arc<dyn StorageBackend>`, `Arc<dyn MetadataStore>`, `Arc<dyn JobQueue>`, `Arc<dyn MediaInspector>`, `Arc<dyn TranscodeEngine>`, `Arc<dyn Packager>`, `Arc<dyn WebhookNotifier>`, `AppConfig`
- Produces:
  - `pub struct CancellationRegistry` (`register(video_id)`, `cancel(video_id)`, `remove(video_id)`)
  - `pub struct PipelineOrchestrator` with:
    - `pub async fn process_job(&self, job: TranscodeJob) -> CoreResult<()>`
    - `pub async fn run_worker_loop(&self, worker_id: String, shutdown: CancellationToken)`

- [ ] **Step 1: Write failing orchestrator unit tests using lightweight in-memory mock traits in `crates/stream-worker/tests/orchestrator_tests.rs`**

```rust
#[tokio::test]
async fn orchestrator_processes_job_uploads_cmaf_and_cleans_staging() {
    let ctx = TestHarness::new().await;
    ctx.orchestrator.process_job(test_job("vid_1")).await.unwrap();
    let video = ctx.meta.get_video("vid_1").await.unwrap();
    assert_eq!(video.status, VideoStatus::Ready);
    assert!(!ctx.staging_exists("job_1"));
}

#[tokio::test]
async fn orchestrator_aborts_commit_if_video_deleted_mid_processing() {
    let ctx = TestHarness::new_with_delete_mid_transcode("vid_1").await;
    let res = ctx.orchestrator.process_job(test_job("vid_1")).await;
    assert!(matches!(res, Err(CoreError::Cancelled)));
    assert!(!ctx.storage_has_cmaf("vid_1"));
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-worker orchestrator`
Expected: FAIL

- [ ] **Step 3: Implement `cancellation.rs` and `orchestrator.rs`**
  - Use `tokio::sync::Semaphore::new(cfg.transcoder.max_concurrent_jobs)` in `run_worker_loop` to bound concurrent jobs cleanly.
  - Inside `process_job`:
    1. Create `TempDirGuard` at `{raw_staging_dir}/{job.id}`; spawn lease heartbeat task (`lease_secs / 3`).
    2. Transition `Processing` (0%). Download/stage `raw/source` from `StorageBackend` to local scratch.
    3. `MediaInspector::probe` → `AbrLadderPlanner::plan` → `TranscodeEngine::transcode` (reporting throttled `progress_pct` updates to `MetadataStore` every >=5% change).
    4. `Packager::package` → check `MetadataStore` not `Deleted` & `!cancel.is_cancelled()` → stream all packaged files + `poster.jpg` to `StorageBackend` under `videos/{id}/cmaf/...` & `thumbnails/poster.jpg`.
    5. Re-check not `Deleted`; save `Rendition` rows + transition `Ready`; if `delete_raw_after_ready`, delete `videos/{id}/raw/`; complete job; dispatch `WebhookNotifier` (non-fatal if webhook fails).
    6. On error/cancel: map `Cancelled` cleanly without overwriting `Deleted`, otherwise fail job with retry or mark `Failed` + `video.failed` webhook.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-worker`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-worker
git commit -m "feat(worker): implement PipelineOrchestrator with lease heartbeats and cancel guards"
```
