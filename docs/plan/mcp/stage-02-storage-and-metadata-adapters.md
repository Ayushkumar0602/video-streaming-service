# Stage 2: Storage (`OpenDAL`) & Metadata/Queue (`SQLite`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the `StorageBackend` adapter (`stream-storage` using Apache `opendal` for LocalFS + S3-ready config + chunked upload lifecycle) and the durable `MetadataStore` + `JobQueue` adapters (`stream-metadata` and `stream-queue` backed by SQLite via `sqlx`).

**Architecture:** `OpenDalStorage` hides local disk vs S3 behind one `Operator` while handling resumable `tus` chunk assembly safely across single or multi-process deployments. `SqliteMetadataStore` and `SqliteJobQueue` run embedded migrations in WAL mode with `busy_timeout`, atomic state transitions, and timed job leases so server restarts never lose or double-run jobs.

**Tech Stack:** Rust 2021, `opendal` (`0.59` or latest compatible `0.5x`, `services-fs`, `services-s3`), `sqlx` (`0.8` or `0.9`, `runtime-tokio`, `sqlite`), `tokio`, `tokio-util`, `futures-util`, `stream-core`.

**Spec:** [2026-11-28-video-streaming-service-design.md](../../superpowers/specs/2026-11-28-video-streaming-service-design.md)

## Global Constraints
- Must implement `StorageBackend`, `MetadataStore`, and `JobQueue` from `stream-core` without leaking `opendal` or `sqlx` types outside their crates.
- All file streaming (`put_stream`, `open_read`, `append_upload_chunk`) MUST use bounded chunk buffers (e.g., 64 KiB) and never load full video files into memory.
- SQLite MUST enable `PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;` on pool initialization.
- `LocalFS` `append_upload_chunk` MUST verify `offset == current_file_len` atomically (returning `CoreError::Conflict` on mismatch) and avoid partial corrupt writes.

## Review Focus
- Race condition when two `PATCH` requests hit the same `upload_id` concurrently -> guarded by per-upload async mutex + exact file-length/offset check before writing.
- Byte-range `open_read` requested with `end >= file_size` or `start > end` -> clamped/validated cleanly to return `CoreError::Validation` instead of panicking inside OpenDAL.
- Worker process killed (`SIGKILL`) mid-transcode -> `SqliteJobQueue::claim_next` reclaims expired leases (`lease_expires_at <= now`) up to `max_attempts`, then marks the video `Failed`.
- Deleting a video while a job is queued/running -> `transition_video_status` to `Deleted` prevents a stale worker from flipping `Deleted` back to `Ready`.
- `public_base_url` trailing slash inconsistencies (`https://cdn.example.com/` vs `https://cdn.example.com`) -> `public_url()` normalizes slashes cleanly.

---

### Task 1: `stream-storage` (`OpenDalStorage` + LocalFS/S3 Builder + Byte-Range Reads)

**Files:**
- Modify: `Cargo.toml` (add `crates/stream-storage` member + `opendal` / `futures-util` workspace deps)
- Create: `crates/stream-storage/Cargo.toml`
- Create: `crates/stream-storage/src/lib.rs`
- Create: `crates/stream-storage/tests/storage_integration.rs`

**Interfaces:**
- Consumes: `stream_core::{StorageBackend, StorageConfig, StorageBackendKind, ObjectMeta, UploadHandle, CoreError, CoreResult, BoxAsyncRead, ByteStream}`
- Produces: `pub struct OpenDalStorage` with `pub async fn from_config(cfg: &StorageConfig) -> CoreResult<Self>`

- [ ] **Step 1: Write the failing test in `crates/stream-storage/tests/storage_integration.rs`**

```rust
#[tokio::test]
async fn local_storage_streams_put_range_read_and_delete_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        backend: StorageBackendKind::Local,
        local_root: dir.path().to_path_buf(),
        public_base_url: Some("https://cdn.example.com/".into()),
        ..Default::default()
    };
    let store = OpenDalStorage::from_config(&cfg).await.unwrap();
    store.put_bytes("videos/v1/cmaf/init.mp4", Bytes::from_static(b"0123456789")).await.unwrap();
    let meta = store.stat("videos/v1/cmaf/init.mp4").await.unwrap();
    assert_eq!(meta.size, 10);
    let bytes = collect_stream(store.open_read("videos/v1/cmaf/init.mp4", Some(2..=5)).await.unwrap()).await;
    assert_eq!(&bytes[..], b"2345");
    assert_eq!(
        store.public_url("videos/v1/cmaf/init.mp4").as_deref(),
        Some("https://cdn.example.com/videos/v1/cmaf/init.mp4")
    );
    store.delete_prefix("videos/v1/").await.unwrap();
    assert!(matches!(store.stat("videos/v1/cmaf/init.mp4").await, Err(CoreError::NotFound(_))));
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p stream-storage`
Expected: FAIL

- [ ] **Step 3: Implement `OpenDalStorage::from_config` and core `StorageBackend` methods**
  - Create `local_root` directory via `tokio::fs::create_dir_all` when `backend == Local`.
  - Wire `opendal::services::Fs` and `opendal::services::S3` (`bucket`, `region`, optional `endpoint`) + `LoggingLayer` / `RetryLayer`.
  - Implement `put_stream`, `put_bytes`, `open_read` (validating `range` against `stat` size), `stat`, `delete_prefix`, and normalized `public_url`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test -p stream-storage`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/stream-storage
git commit -m "feat(storage): add OpenDalStorage with LocalFS/S3 config and byte-range reads"
```

---

### Task 2: Resumable Chunked Upload Lifecycle in `OpenDalStorage`

**Files:**
- Modify: `crates/stream-storage/src/lib.rs`
- Create: `crates/stream-storage/src/upload.rs`
- Modify: `crates/stream-storage/tests/storage_integration.rs`

**Interfaces:**
- Consumes: `UploadHandle` from `stream-core`
- Produces: `init_upload`, `append_upload_chunk`, `finalize_upload`, `abort_upload` implementations on `OpenDalStorage`

- [ ] **Step 1: Write the failing chunked upload test in `crates/stream-storage/tests/storage_integration.rs`**

```rust
#[tokio::test]
async fn chunked_upload_appends_validates_offset_and_finalizes() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path()).await;
    let handle = store.init_upload("up_1", "videos/v1/raw/source.mp4").await.unwrap();
    let off1 = store.append_upload_chunk(&handle, 0, Box::new(std::io::Cursor::new(b"hello "))).await.unwrap();
    assert_eq!(off1, 6);
    let bad = store.append_upload_chunk(&handle, 2, Box::new(std::io::Cursor::new(b"xx"))).await;
    assert!(matches!(bad, Err(CoreError::Conflict(_))));
    let off2 = store.append_upload_chunk(&handle, 6, Box::new(std::io::Cursor::new(b"world"))).await.unwrap();
    assert_eq!(off2, 11);
    store.finalize_upload(&handle, "videos/v1/raw/source.mp4").await.unwrap();
    let data = collect_stream(store.open_read("videos/v1/raw/source.mp4", None).await.unwrap()).await;
    assert_eq!(&data[..], b"hello world");
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p stream-storage chunked_upload`
Expected: FAIL

- [ ] **Step 3: Implement `upload.rs`**
  - For `Local`: write staging file at `{local_root}/uploads/{upload_id}/part.bin` guarded by a per-`upload_id` async mutex, verify `current_len == offset` (else `CoreError::Conflict`), append streamed bytes, and on `finalize_upload` atomically move into `{local_root}/{target_key}`.
  - For `S3`: stage parts under `uploads/{upload_id}/parts/{offset}` or multipart writer behind the same `StorageBackend` trait.

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test -p stream-storage`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-storage
git commit -m "feat(storage): implement offset-safe resumable upload chunking"
```

---

### Task 3: `stream-metadata` (`SqliteMetadataStore` + Embedded Migrations)

**Files:**
- Modify: `Cargo.toml` (add `crates/stream-metadata` member + `sqlx` workspace dep)
- Create: `crates/stream-metadata/Cargo.toml`
- Create: `crates/stream-metadata/migrations/0001_init.sql`
- Create: `crates/stream-metadata/src/lib.rs`
- Create: `crates/stream-metadata/tests/metadata_integration.rs`

**Interfaces:**
- Consumes: `stream_core::{MetadataStore, VideoAsset, VideoStatus, Rendition, UploadSession, CoreError, CoreResult}`
- Produces: `pub struct SqliteMetadataStore` with `pub async fn connect_and_migrate(database_url: &str) -> CoreResult<Self>` and `pub fn pool(&self) -> &SqlitePool`

- [ ] **Step 1: Write the failing metadata test in `crates/stream-metadata/tests/metadata_integration.rs`**

```rust
#[tokio::test]
async fn metadata_enforces_state_transitions_and_persists_renditions() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:").await.unwrap();
    let asset = VideoAsset::new_vod("vid_1", Some("Demo".into()), Some("demo.mp4".into()), None);
    let upload = test_upload("up_1", "vid_1", 100);
    store.create_video(&asset, &upload).await.unwrap();
    store.transition_video_status("vid_1", VideoStatus::Queued, None, None).await.unwrap();
    store.transition_video_status("vid_1", VideoStatus::Deleted, None, None).await.unwrap();
    let res = store.transition_video_status("vid_1", VideoStatus::Ready, None, None).await;
    assert!(matches!(res, Err(CoreError::InvalidState { .. })));
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p stream-metadata`
Expected: FAIL

- [ ] **Step 3: Implement SQLite schema (`0001_init.sql`) and `SqliteMetadataStore`**
  - Tables: `videos`, `upload_sessions`, `renditions`, `jobs` matching all fields of `VideoAsset`, `UploadSession`, `Rendition`, and `TranscodeJob` from `stream-core`.
  - Enable WAL, `foreign_keys=ON`, `busy_timeout=5000`; create parent directory for file-backed SQLite URLs; run `sqlx::migrate!("./migrations")`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test -p stream-metadata`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/stream-metadata
git commit -m "feat(metadata): implement SqliteMetadataStore with WAL migrations and state checks"
```

---

### Task 4: `stream-queue` (`SqliteJobQueue` with Leases & Crash Recovery)

**Files:**
- Modify: `Cargo.toml` (add `crates/stream-queue` member)
- Create: `crates/stream-queue/Cargo.toml`
- Create: `crates/stream-queue/src/lib.rs`
- Create: `crates/stream-queue/tests/queue_integration.rs`

**Interfaces:**
- Consumes: `stream_core::{JobQueue, TranscodeJob, CoreResult}`, `sqlx::SqlitePool`
- Produces: `pub struct SqliteJobQueue` with `pub fn new(pool: SqlitePool) -> Self`

- [ ] **Step 1: Write the failing lease-recovery and retry test in `crates/stream-queue/tests/queue_integration.rs`**

```rust
#[tokio::test]
async fn job_queue_reclaims_expired_lease_and_exhausts_max_attempts() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:").await.unwrap();
    let asset = VideoAsset::new_vod("vid_1", None, Some("a.mp4".into()), None);
    meta.create_video(&asset, &test_upload("up_1", "vid_1", 10)).await.unwrap();
    meta.transition_video_status("vid_1", VideoStatus::Queued, None, None).await.unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());
    let job_id = queue.enqueue("vid_1", 2).await.unwrap();

    let claimed = queue.claim_next("worker_a", 0).await.unwrap().unwrap();
    assert_eq!(claimed.id, job_id);
    assert_eq!(claimed.attempts, 1);

    let reclaimed = queue.claim_next("worker_b", 60).await.unwrap().unwrap();
    assert_eq!(reclaimed.attempts, 2);
    queue.fail(&job_id, "worker_b", "ffmpeg failed", 0).await.unwrap();
    assert!(queue.claim_next("worker_c", 60).await.unwrap().is_none());
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p stream-queue`
Expected: FAIL

- [ ] **Step 3: Implement `SqliteJobQueue`**
  - Use `BEGIN IMMEDIATE` in `claim_next` to atomically pick one non-deleted video's job where `(status = 'pending' AND next_run_at <= now) OR (status = 'leased' AND lease_expires_at <= now)` and `attempts < max_attempts`, updating `attempts = attempts + 1`, `claimed_by`, `lease_expires_at`.
  - Implement `heartbeat`, `complete`, and `fail`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test -p stream-queue`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/stream-queue
git commit -m "feat(queue): implement durable SqliteJobQueue with lease recovery and retries"
```
