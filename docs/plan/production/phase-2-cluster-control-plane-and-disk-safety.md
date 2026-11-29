# Phase 2 — Cluster Control Plane, Cross-Pod Sync, Per-Tenant BYOS & Disk Safety

**Priority:** High (Prerequisite for ECS Fargate, EKS Kubernetes, and Multi-Node EC2 Auto-Scaling)  
**Crates Touched:** `stream-core`, `stream-metadata`, `stream-storage`, `stream-api`, `stream-worker`, `stream-server`

---

## 1. Implementation Plan (LLD & SOLID Design)

### 1.1 Replace Single-Node `r2-runtime.json` with Shared Cluster `storage_profiles` (`MetadataStore` + `StorageResolver`)
* **Problem:** `./data/r2-runtime.json` lives on one container's disk (`RuntimeStorageResolver`). Adding API Replica #2 or separating `Api` and `Worker` pods in ECS/EKS causes split-brain (`storage location 'r2' is not configured on this server`).
* **Design (ISP + Multi-Tenant BYOS):**
  * **Interface Segregation:** Split `StorageResolver` (fast hot-path lookup used on uploads, workers, and streams) from `StorageProfileRegistry` (admin CRUD & test probe control plane).
  * **Named Storage Profiles & Per-Tenant BYOS:** Instead of only `"local"` vs `"r2"`, move to profile IDs (`storage_location` stores e.g. `"local"`, `"r2-default"`, `"tenant-acme-r2"`, `"aws-us-east-s3"` — keeping `"local"` and `"r2"` aliases 100% backward compatible!).
  * **Database Schema (SQLite migration `0009` & Postgres parity):**
    * `storage_profiles`:
      - `id TEXT PRIMARY KEY` (e.g. `"r2"`, `"tenant-acme-r2"`)
      - `tenant_id TEXT NULL` (`NULL` = platform global profile, non-null = tenant-owned BYOS isolated to that tenant)
      - `provider TEXT NOT NULL` (`"local" | "s3" | "r2" | "azblob" | "gcs"`)
      - `config_json TEXT NOT NULL` (non-secret structural settings: bucket, endpoint, region, public_base_url, edge_mode, delete_raw_after_ready)
      - `encrypted_secrets_json TEXT` (`EncryptedSecret` envelope ciphertext sealed via `SecretCipher` from Phase 1)
      - `is_default_upload BOOLEAN NOT NULL DEFAULT FALSE`
      - `enabled BOOLEAN NOT NULL DEFAULT TRUE`
      - `version INTEGER NOT NULL DEFAULT 1` (optimistic CAS / cache epoch!)
      - `last_verified_at`, `created_at`, `updated_at`
    * Partial unique index / invariant: at most one global `is_default_upload = TRUE` (and optional per-tenant default).

### 1.2 Cross-Pod Hot-Reload & Cache/Cancel Synchronization (`ClusterControlBus`)
* **Problem:** When API Pod #1 updates `storage_profiles`, deletes a video, or cancels a job, peer API Pods and Worker Pods keep stale in-memory state (`StorageResolver`, `ManifestCache`, `ReadyStatusCache`, `CancellationRegistry`, `TokenBucketRateLimiter`).
* **Design (DIP — Event Bus Port):**
  * Define a small `ClusterControlBus` trait in `stream-core`:
    ```rust
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum ClusterEvent {
        StorageProfileChanged { profile_id: String, version: i64 },
        VideoInvalidated { video_id: String },
        VideoCancelled { video_id: String },
    }
    ```
  * Implementations:
    1. `InProcessControlBus` (single-node / `--mode all` tests).
    2. `PostgresNotifyControlBus` (uses Postgres `LISTEN stream_control_events` / `NOTIFY` — zero extra infrastructure when running RDS/Postgres!).
    3. `RedisControlBus` (optional Redis Pub/Sub for high-fanout EKS clusters, plus optional `RedisRateLimiter` / `RedisManifestCache`).
  * **Fallback safety (Zero Single Point of Failure):** Even if a Pub/Sub notification drops, `StorageResolver` checks `storage_profiles.version` on unknown profile ID or periodic 30s background sync, and `CancellationRegistry` retains `heartbeat_checked` SQL fallback every 20s.

### 1.3 Worker Disk-Quota Backpressure & Ephemeral Cleanup (`stream-worker`)
* **Problem:** `claim_next` claims jobs blindly without verifying free space in `raw_staging_dir` (`./data/tmp`), causing `ENOSPC` crashes on ECS Fargate (20 GiB disk) or small EKS `emptyDir` mounts when concurrent jobs run.
* **Design:**
  * Add `StagingDiskGuard` / `WorkerHealthProbe` in `stream-worker`:
    * Before `claim_next`, query `statvfs` / `fs2` free bytes on `transcoder.raw_staging_dir`.
    * Enforce `worker.min_free_staging_bytes` (e.g., `max(2 GiB, 3 * source_size)` or configurable floor, default `2 GiB`): if free disk is below threshold, skip `claim_next`, log `WARN`, increment Prometheus gauge `stream_worker_staging_pressure`, and back off cleanly so another healthy worker pod claims the job!
  * Add startup orphan `./data/tmp` sweep: on clean worker boot, delete leftover `./data/tmp/<video>-<job>` directories older than lease timeout that no longer match an active lease owned by this host.

### 1.4 S3/R2 Orphan Multipart Upload Reaper (`stream-worker` + `stream-storage`)
* **Problem:** If a process receives `SIGKILL` or loses network mid-`PUT` / mid-`tus` S3/R2 upload before `PutStreamAbortGuard` runs, unfinished multipart parts accumulate silently in Cloudflare R2 / AWS S3 and keep costing storage.
* **Design:**
  * Extend `UploadCoordinator` / `StorageMaintenance` optional capability (`list_and_abort_stale_multipart(older_than)` via `aws`/S3 `ListMultipartUploads` + `AbortMultipartUpload` or OpenDAL `lister_with("").recursive(true)` for staged `uploads/` prefixes).
  * Run periodic cleanup alongside `cleanup_expired_uploads` (plus verify and log bucket lifecycle recommendation in `/v1/storage/r2/test` response / UI checklist!).

### 1.5 Graceful Migration from Legacy `r2-runtime.json`
* On boot, if `storage_profiles` is empty and `./data/r2-runtime.json` exists, one-time atomic import seals the secret with `SecretCipher`, inserts `"r2"` into `storage_profiles`, and renames `./data/r2-runtime.json` to `.migrated.bak` (zero-downtime upgrade for existing EC2 installs!).

---

## 2. Testing Plan (Phase 2)

| Layer | Test Cases & Verification Method |
| :--- | :--- |
| **Multi-Pod Integration (`stream-api` + `stream-worker`)** | 1. **Two-Pod Split Test:** Instantiate **Node A (`Api` only)** and **Node B (`Worker` only)** sharing one SQLite/Postgres DB and an `InProcessControlBus` (and Postgres `LISTEN/NOTIFY` test when `TEST_DATABASE_URL` is set). Call `PUT /v1/storage/r2` on Node A -> verify Node B resolves `"r2"` immediately and processes an R2 job without restart!<br>2. **Cross-Pod Cancel & Cache Evict:** Trigger `DELETE /v1/videos/{id}` on Node A -> verify Node B invalidates `ReadyStatusCache` / `ManifestCache` and aborts active transcode on Node B.<br>3. **Per-Tenant BYOS Isolation:** Tenant A attaches `tenant-a-r2`; Tenant B attempts to select `tenant-a-r2` on `POST /v1/videos` -> must reject with `403 Forbidden`! |
| **Migration & Upgrade** | 4. Seed pre-Phase-2 `./data/r2-runtime.json` -> boot server -> confirm credentials migrate encrypted into `storage_profiles`, plaintext `.json` is removed/archived, and existing `"local"` + `"r2"` videos remain 100% playable. |
| **Disk Watermark & Crash Recovery** | 5. Inject fake low-free-disk `StagingDiskProbe` below watermark -> verify worker refuses `claim_next` (job remains `pending` for healthy peer worker) and increments `stream_worker_staging_pressure` metric.<br>6. Simulate stale staging folder + failed upload lease -> verify startup reaper and `cleanup_expired_uploads` reclaim disk and S3 staged prefixes cleanly. |

---

## 3. Audit Plan (Phase 2 Gate)

* [ ] **Stateless API/Worker Pod Audit:** Verify `docker compose` / ECS task with **zero shared filesystem** (read-only rootfs except `/tmp` staging on worker, shared Postgres DB only) can scale to 3 API containers + 3 Worker containers with `PUT /v1/storage/*` hitting any arbitrary API pod.
* [ ] **Tenant Isolation Audit:** Verify non-admin tenant keys can **never** list, probe, use, or delete another tenant's `storage_profiles` or global admin secret metadata.
* [ ] **Race & Optimistic Concurrency Audit:** Concurrent `PUT /v1/storage/r2` or `POST /v1/storage/target` calls must serialize cleanly via DB transactions / `version` CAS without leaving zero defaults or two concurrent defaults.
* [ ] **CI Gates:** `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`.
