# Stage 11: Low-Contention Worker Queue, Cross-Pod Cancellation, Concurrent Uploads & Split Runtimes

> **Goal:** Eliminate empty-queue `BEGIN IMMEDIATE` write-lock storms, enable cross-pod video deletion cancellation when API and Worker run separately, stop doubling local raw disk copies, parallelize CMAF artifact uploads, and cleanly split API vs Worker server bootstrap.

**Addresses Audit Flaws:** Flow B (`claim_next` 500ms `BEGIN IMMEDIATE` contention, process-local `CancellationRegistry`, double `stage_source` copy on LocalFS, sequential `upload_artifacts`) and Flow E (`build_runtime_with_logs` probing FFmpeg/Shaka even in `ServerMode::Api`).

---

## 1. Architecture & SOLID Design

```
API Pod (--mode api)                     Worker Pod (--mode worker)
─────────────────────                    ──────────────────────────
DELETE /v1/videos/{id}                   HeartbeatGuard (every ~10–15s)
   │ Marks videos.status='deleted'          │ queue.heartbeat() ALSO checks
   └─► Queue/Metadata DB                    │   videos.status == 'deleted'
                                            ▼
                                         HeartbeatStatus::CancelRequested
                                            └─► Triggers local CancellationToken
                                                (kills ffmpeg subprocess immediately!)
```

### SOLID Mapping
- **ISP (`stream-core::ports`):** Return typed `HeartbeatOutcome` (`Active` | `Cancelled`) from `JobQueue::heartbeat` so lease renewal and remote cancellation piggyback on one round-trip.
- **SRP (`stream-server`):** Split runtime composition into `build_api_runtime` and `build_worker_runtime`—API pods do not probe `ffmpeg`/`packager` or instantiate transcode pipelines.
- **LSP (`stream-storage`):** Add defaulted `local_file_path(&self, key: &str) -> Option<PathBuf>` on `StorageBackend` (`Some` only on LocalFS; `None` on S3), letting workers hardlink/read directly without breaking S3 portability.

---

## 2. Detailed Implementation Tasks & Edge Cases

### Task 1: Read-First Queue Claiming, Idle Backoff & Remote Cancellation (`stream-core`, `stream-queue`, `stream-worker`)
- **Files:** `crates/stream-core/src/ports.rs`, `crates/stream-queue/src/lib.rs`, `crates/stream-worker/src/orchestrator.rs`
- **Changes:**
  1. **Zero-Write-Lock Empty Poll (`SqliteJobQueue::claim_next`):**
     - Before executing `ImmediateTx::begin`, run a lock-free WAL read (`SELECT 1 FROM jobs j INNER JOIN videos v ON v.id = j.video_id WHERE v.status != 'deleted' AND j.attempts < j.max_attempts AND ((j.status = 'pending' AND j.next_run_at <= ?1) OR (j.status = 'leased' AND j.lease_expires_at <= ?1)) LIMIT 1`).
     - If nothing is claimable, return `Ok(None)` **immediately with zero write lock acquisition**. Only open `ImmediateTx` when work is actually present!
  2. **Adaptive Idle Backoff with Jitter (`orchestrator.rs`):**
     - Replace fixed `500ms` sleep when `claim_next` returns `None` with adaptive backoff (`500ms -> 1s -> 2s -> 4s` cap + `±15%` deterministic/random jitter), resetting immediately to `0ms` when a job completes or whenever a local notification channel triggers (`Notify` in `--mode all`).
  3. **Remote Cancellation via Heartbeat (`HeartbeatOutcome`):**
     - Update `JobQueue::heartbeat` (or add `heartbeat_with_status` defaulting to `Active`) to check `videos.status` inside the lease update:
       - If `videos.status = 'deleted'`, return `Ok(HeartbeatOutcome::CancelRequested)`!
     - Inside `HeartbeatGuard` (`orchestrator.rs`), if `CancelRequested` is returned (in addition to local `CancellationRegistry`), call `cancel.cancel()` immediately! Result: `DELETE /v1/videos/{id}` on an API pod terminates `ffmpeg` on a remote worker pod within one heartbeat interval (`<= 10s`), saving 90%+ wasted GPU/CPU on cancelled long encodes!

### Task 2: Bounded Parallel Artifact Upload & Atomic Manifest Publish Ordering (`stream-worker`)
- **Files:** `crates/stream-worker/src/orchestrator.rs`
- **Changes:**
  1. **Bounded Concurrent Upload (`upload_artifacts`):**
     - Partition collected CMAF files into **segments/media/thumbnails** (`seg_*.m4s`, `init.mp4`, `media.mp4`, `poster.jpg`, `sprite.jpg`) vs **playlists/manifests** (`v_*/playlist.m3u8`, `v_*/iframe.m3u8`, `storyboard.vtt`, `master.m3u8`, `manifest.mpd`).
     - Upload binary segments/media concurrently using `futures_util::stream::iter(...).buffer_unordered(8)` with immediate short-circuit cancellation if `cancel.is_cancelled()` fires or any single upload fails!
     - Upload playlists & root manifests (`master.m3u8`, `manifest.mpd`) **last** so CDN/origin never sees a playlist pointing to un-uploaded media segments.
  2. **LocalFS Zero-Double-Copy `stage_source`:**
     - Add defaulted `StorageBackend::local_file_path(&self, _key: &str) -> Option<PathBuf> { None }` implemented cleanly by `OpenDalStorage` (`StorageBackendKind::Local`).
     - In `stage_source`, attempt `tokio::fs::hard_link(&src, input_path)` first when `local_file_path` returns `Some`; if cross-device (`EXDEV`) or S3 (`None`), fall back seamlessly to existing streaming `tokio::io::copy`.
     - **Edge Case:** Hardlinks share inode safely while `ffmpeg` only opens `input.mp4` read-only (`-i input.mp4`), and `TempDirGuard::cleanup` unlinks only the staging hardlink without touching `raw/source.mp4`! Verify deletion test explicitly!

### Task 3: Split `ServerMode::Api` vs `ServerMode::Worker` Runtime Bootstrap (`stream-server`)
- **Files:** `crates/stream-server/src/{lib.rs,main.rs}`
- **Changes:**
  - Extract shared DB/Storage/Logs setup helper, then build **only** API dependencies (`AppState`, `ManifestCache`, `ReadyStatusCache`, `Router`) when `mode == ServerMode::Api`—skipping `detect_capabilities`, `FfprobeInspector`, `FfmpegTranscoder`, `AutoPackager`, and `PipelineOrchestrator`!
  - In `/healthz`, report `worker_enabled: bool` (`mode != Api`) and omit spurious `"ffmpeg: missing"` warnings on lean API-only containers.
  - Ensure `AppState::capabilities` accurately reports `None` / disabled tool flags on API-only nodes without breaking `HealthzResponse` JSON backwards compatibility.

---

## 3. Verification & Success Criteria
- `SqliteJobQueue::claim_next` concurrency stress test proves 0 SQLite write-lock errors when 16 concurrent worker loops poll an empty WAL database while API uploads execute simultaneously.
- Remote cancellation integration test (simulating separated API and Worker with empty `CancellationRegistry` on worker) confirms deleting a `Processing` video stops the worker via `HeartbeatOutcome::CancelRequested` within 1 heartbeat tick.
- `upload_artifacts` ordering test verifies `master.m3u8` / `manifest.mpd` are always written after all `.m4s` / `.mp4` media objects, and error in chunk 3 aborts remaining concurrent uploads cleanly.
- `LocalFS` hardlink staging test confirms `input.mp4` cleanup leaves `raw/source.mp4` intact on disk.
