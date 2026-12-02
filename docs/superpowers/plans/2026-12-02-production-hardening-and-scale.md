# Production Multi-Infra, Resilience, YouTube-Grade ABR & Scale Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:executing-plans` (Native, credit-efficient) or `superpowers:subagent-driven-development` to execute phase-by-phase with mandatory testing and review gates at the end of every phase.

**Goal:** Deliver hardened, self-healing, cost-efficient container images (`control-plane`, `worker`), `streamctl`, and operator docs that are **100% vendor-independent** at the core and run optimally across **any infrastructure or cloud provider** (bare-metal VMs, Docker/Compose, any Kubernetes [EKS/GKE/AKS/k3s], AWS ECS/Lambda, GCP Cloud Run/Functions/GCS, Azure Blob/Functions, Cloudflare R2, MinIO/Ceph, self-hosted Nginx/CDN)—with full declarative control via `streamstudio.io/v1alpha1` manifests and zero source edits by clients.

**SOLID & Vendor-Neutral Architecture:**
- **Vendor-Agnostic Core (`stream-core`, `stream-worker`, `stream-api`, `stream-metadata`, `stream-media`):** Core orchestrators, upload state machines, deletion outbox, ABR engine, and security layers depend **only** on open standards (POSIX, HTTP/TUS, HLS/CMAF/DASH, PostgreSQL/SQLite, OpenMetrics/Prometheus, SigV4/SAS/OAuth2 abstractions via `ports.rs`)—never on AWS/GCP/Azure SDKs or vendor-specific APIs.
- **Isolated Pluggable Adapters:** Cloud-specific mechanisms (e.g., `ecs_task` SigV4 adapter, GCS Resumable adapter, Azure `PutBlock` SAS adapter, CloudFront/generic HMAC edge signers) live strictly inside adapter modules implementing traits (`ComputeExecutor`, `MultipartStorage`, `EdgeUrlSigner`, `SecretCipher`, `EncryptionKeyProvider`) and can be swapped via manifest config without touching core code.
- **Universal Image Compatibility:** The same `worker` image runs everywhere via standard entrypoints: `--mode worker` (long-lived VM/K8s Deployment), `--mode worker-once` (Kubernetes `batch/v1` Job / Batch), and `--mode worker-http` (stateless HTTP/serverless function runtime for Lambda, Cloud Run, Azure Functions, Modal, Nomad, or edge VMs).

**Tech Stack:** Rust (Tokio, Axum, Tower-HTTP, SQLx [Postgres + SQLite], OpenDAL, AWS SigV4 [ECS + S3 Multipart], Unix `statvfs`/process groups), FFmpeg & Shaka Packager, Browser MSE / `hls.js` custom ABR engine, Prometheus + Grafana, Docker multi-arch images.

---

## Global Constraints & Review Focus

- **Dual DB Parity:** Every schema migration MUST have matching SQL in both `crates/stream-metadata/migrations/` (SQLite) and `crates/stream-metadata/migrations_postgres/` (Postgres), with `MetadataStore` integration tests running on SQLite in CI and Postgres when `TEST_POSTGRES_URL` is provided.
- **Backward Compatibility:** All existing `STREAM_*` env vars, API routes, and `streamstudio.io/v1alpha1` manifests continue to parse without breaking changes.
- **Zero Secret Leakage:** No tokens, API keys, DB URLs, `STREAM_MASTER_KEY`, or S3 secrets in logs, Prometheus labels, `export` manifests, or error messages.
- **5 Failure Modes Pinned by Automated Tests:**
  1. **Metadata SSRF Bypass:** `169.254.169.254`, `169.254.0.0/16`, `fe80::/10`, `fd00:ec2::254`, `::ffff:169.254.169.254`, and `metadata.google.internal` are unconditionally rejected even when `storage.allow_private_endpoints = true`.
  2. **Reconnect Re-Upload Resumption & 48h Expiry:** Interrupted upload re-uploaded without client-saved `upload_id` matches `(tenant_id, upload_fingerprint, total_bytes)` within `172800s` (2 days) and resumes at exact byte/part offset; tenant isolation prevents cross-tenant leakage; expired incomplete chunks + S3 multipart uploads purge after 48h.
  3. **Async Video Deletion Sub-Service:** `DELETE /v1/videos/{id}` sets `Deleting` tombstone immediately (`GET /streams/*` -> `404`), broadcasts `ClusterEvent::VideoInvalidated` + `VideoCancelled`, retries partial S3 `DeleteObjects` failures cleanly via outbox without leaking objects, and aborts open S3 multipart uploads.
  4. **YouTube-Grade ABR Under High RTT / `307` Redirects:** Payload-only throughput (`tDone - tFirstByte`, ignoring TTFB/redirect latency) + `< 64 KB` init/audio chunk filtering + trimmed dual-EWMA + buffer hysteresis keeps fast internet connections at top resolution (`1080p`/`720p`) without false low-speed lock-in.
  5. **Admin Isolation & Cross-Infra Dispatch:** `admin_bootstrap_token` succeeds on `:9090` (`admin_listen_addr`) under `api_key`/`jwt`/`oidc` while `:8080/admin/` returns `404`; `EcsTaskExecutor` signs real AWS SigV4 `RunTask`, `KubernetesJobExecutor` handles `409 Conflict` + `secretRef`, and `worker-http` rejects forged `job_token` callbacks (`401`).

---

## Phase 1: Universal Multi-Infra Orchestration, Declarative Config & Core Resilience

### Task 1: Manifest-Driven Config Liberty, Security Preflight & Flexible Env Lists
**Files:**
- Modify: `crates/stream-core/src/config.rs`
- Modify: `crates/stream-core/src/manifest.rs`
- Modify: `crates/stream-media/src/ffmpeg.rs`, `crates/stream-media/src/shaka.rs` (consume exposed config knobs)
- Test: `crates/stream-core/src/config.rs`, `crates/stream-core/src/manifest.rs`

**Exact Interfaces:**
```rust
// crates/stream-core/src/config.rs
pub fn deserialize_string_or_seq<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>;

// New / expanded config structs:
pub struct SecurityConfig {
    // existing fields +
    pub embed_frame_ancestors: Vec<String>,     // default: [] -> X-Frame-Options: DENY on /admin, SAMEORIGIN on /watch
    pub enable_hsts: bool,                      // default: true (emitted when X-Forwarded-Proto == https or TLS active)
    pub hsts_max_age_secs: u64,                 // default: 31536000
    pub csp_extra_media_origins: Vec<String>,   // default: []
}
```
```rust
// crates/stream-core/src/manifest.rs — expand RuntimePolicySpec & ComputeAttachmentSpec
pub struct RetentionPolicySpec {
    pub upload_retention_secs: u64,        // default: 172800 (48h = 2 days)
    pub enable_upload_resumption: bool,    // default: true
    pub recommended_chunk_bytes: u64,      // default: 8 * 1024 * 1024 (8 MiB)
    pub deletion_batch_size: usize,        // default: 1000
    pub deletion_max_retries: u32,         // default: 12
}
pub struct AbrPlayerPolicySpec {
    pub strategy: String,                  // "youtube_balanced" | "aggressive" | "conservative"
    pub default_bandwidth_bps: u64,        // default: 8_000_000 (8 Mbps optimistic floor if unknown)
    pub min_payload_sample_bytes: u64,     // default: 65_536 (64 KB)
    pub min_buffer_secs: u32,              // default: 8
    pub max_buffer_secs: u32,              // default: 30
    pub direct_segment_uris: bool,         // default: false (when true + public_base_url, skip 307 hop)
}
pub struct SecurityPolicySpec {
    pub cors_allowed_origins: Vec<String>,
    pub embed_frame_ancestors: Vec<String>,
    pub enable_hsts: bool,
    pub csp_extra_media_origins: Vec<String>,
}
// RuntimePolicySpec gains: retention, abr_player, security, worker_runtime (max_concurrent_jobs, poll_interval_ms, scratch_headroom_mb)
// MediaDefaultsSpec gains: segment_duration_secs (default: 4), gop_size (default: 96)
```
**Security Preflight Validator (`AppConfig::validate` & `PlatformManifestV1::validate`):**
- When `security.hardened == true`: reject `ExternalWebhookExecutor` lacking both `bearer_token` and `hmac_secret`; reject plain `http://` remote executor endpoint (unless `allow_private_endpoints == true` for VPC-internal); reject `EcsTaskExecutor` `FARGATE` missing `subnets`; reject remote K8s `api_endpoint` (`!= in-cluster`) missing CA cert or bearer token.

- [ ] **Step 1: Write failing unit tests**
  - `env_list_parses_both_json_and_csv`: sets `STREAM_TRANSCODER__PROFILES=360p,720p` and `STREAM_SERVER__CORS_ALLOWED_ORIGINS=https://a.com,https://b.com`, verifies deserialized `Vec<String>`.
  - `runtime_policy_manifest_roundtrips_retention_abr_and_security_knobs`: serializes/deserializes YAML `RuntimePolicy` with `upload_retention_secs: 172800`, `abr_player.strategy: "youtube_balanced"`, `media_defaults.segment_duration_secs: 4`.
  - `preflight_validator_blocks_unauthenticated_remote_webhook_and_fargate_without_subnets`.
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-core env_list_parses` (FAIL expected).
- [ ] **Step 3: Implement `deserialize_string_or_seq`, manifest structs, preflight rules, and wire `segment_duration_secs`/`gop_size`/`ffmpeg_threads` into `stream-media`**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-core -p stream-media` PASS.

---

### Task 2: Postgres Cold-Start Retry, Compact Worker Pools & Metadata SSRF Firewall
**Files:**
- Modify: `crates/stream-core/src/config.rs`, `crates/stream-core/src/lib.rs`
- Modify: `crates/stream-metadata/src/postgres.rs:48-80`
- Modify: `crates/stream-server/src/lib.rs:242-265`
- Modify: `crates/stream-storage/src/cluster.rs`, `crates/stream-api/src/routes/storage.rs`

**Exact Interfaces:**
```rust
// crates/stream-core/src/config.rs (DatabaseConfig)
pub connect_retry_max_wait_secs: u64,   // default: 30
pub worker_max_connections: Option<u32>,// default when None in worker/worker-once: 4
pub fn effective_max_connections(&self, mode: ServerMode) -> u32;

// crates/stream-core/src/config.rs (StorageConfig)
pub allow_private_endpoints: bool,      // default: false
// AppConfig helper:
pub fn effective_allow_private_storage_endpoints(&self) -> bool {
    self.storage.allow_private_endpoints || self.webhooks.allow_private_urls
}

// crates/stream-core/src/lib.rs
pub fn validate_storage_endpoint_url(field: &str, raw: &str, allow_private: bool) -> CoreResult<()>;
```
**Metadata SSRF Block Rules (vendor-independent across all clouds, always enforced even if `allow_private == true`):**
- Reject IPv4 `169.254.0.0/16` (AWS/Azure/GCP/DO/OCI IMDS) and `100.100.100.200` (Alibaba IMDS)
- Reject IPv6 link-local `fe80::/10`, AWS IPv6 IMDS `fd00:ec2::254`, IPv4-mapped `::ffff:169.254.x.x`
- Reject metadata hostnames (`metadata.google.internal`, `metadata.goog`, `instance-data`, `169.254.169.254`, `metadata`)

- [ ] **Step 1: Write failing tests**
  - `db_startup_retry_bounds_wait_and_stops_on_cancel`
  - `effective_max_connections_returns_4_for_worker_and_16_for_api`
  - `storage_endpoint_allows_internal_minio_when_private_enabled_but_blocks_imds` (tests `http://stream-minio:9000` OK; `http://169.254.169.254`, `http://[::ffff:169.254.169.254]`, `http://[fd00:ec2::254]`, `http://metadata.google.internal` all `Err`).
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-core storage_endpoint_` (FAIL expected).
- [ ] **Step 3: Implement retry wrapper in `stream-server/src/lib.rs`, pool sizing in `postgres.rs`, and `validate_storage_endpoint_url` in API + Storage Cluster**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-core -p stream-metadata -p stream-storage -p stream-server` PASS.

---

### Task 3: Universal Compute Executors & Adapter Isolation (`crates/stream-worker/src/adapters/`)
**Files:**
- Modify: `crates/stream-core/src/config.rs`, `crates/stream-core/src/domain.rs` (`SignedExecutionEnvelope`), `crates/stream-core/src/manifest.rs` (`ComputeAttachmentSpec`), `crates/stream-core/src/ports.rs`
- Refactor & Modify: `crates/stream-worker/src/compute.rs` -> keep vendor-neutral `ComputeExecutor` dispatch & split executors cleanly into `crates/stream-worker/src/adapters/` (`kubernetes.rs`, `http_webhook.rs`, `ecs.rs`)
- Modify: `crates/stream-worker/src/dispatch.rs`
- Create: `crates/stream-api/src/routes/internal_workers.rs` (`POST /v1/internal/workers/jobs/{id}/progress`, `/complete`)
- Modify: `crates/stream-api/src/routes/mod.rs`, `crates/stream-server/src/lib.rs` (add `ServerMode::WorkerHttp`)

**Exact Interfaces (Vendor-Neutral Core + Swappable Adapters):**
1. **`KubernetesJobExecutor` (`adapters/kubernetes.rs` — CNCF K8s: EKS/GKE/AKS/k3s/Bare-Metal):**
   - Config fields: `namespace`, `api_server_url`, `bearer_token`, `ca_cert_pem: Option<String>`, `image`, `service_account`, `env_from_secrets: Vec<String>`, `env_from_configmaps: Vec<String>`, `image_pull_secrets: Vec<String>`, `cpu_request/limit`, `memory_request/limit`, `ephemeral_storage_request/limit`, `scratch_mount_path: String`, `scratch_size_limit: String`, `node_selector: BTreeMap<String, String>`, `tolerations_json: Option<String>`, `run_as_non_root: bool`, `run_as_user: Option<u64>`, `ttl_seconds_after_finished: u32`.
   - `409 Conflict` on Job POST -> log `job already dispatched` and return `Ok(ComputeDispatchReceipt)`.
2. **`HttpWorkerExecutor` + `ServerMode::WorkerHttp` (`adapters/http_webhook.rs` — Universal VM / Serverless Adapter):**
   - Works identically for **any HTTP worker or serverless platform** (Lambda, Cloud Run, Azure Functions, Modal, Nomad, custom VM pool) via open HMAC-SHA256 / Bearer `SignedExecutionEnvelope`.
   - In `signed_stateless` mode, control plane mints a short-lived HMAC-SHA256 `job_token` (`Claims { job_id, video_id, tenant_id, exp }`) signed with `STREAM_MASTER_KEY`, presigns input source `GET` + output upload target or callback URLs (`/v1/internal/workers/jobs/{id}/progress`, `/complete`), and invokes the HTTP endpoint—zero DB credentials or vendor SDK inside the worker.
   - `stream-server --mode worker-http` exposes `POST /invoke` verifying the signed envelope (`X-Stream-Signature` / `job_token`), transcoding via `TranscodeEngine`/`Packager`, uploading outputs, and posting callbacks.
3. **`EcsTaskAdapter` (`adapters/ecs.rs` — Optional Isolated AWS ECS Adapter):**
   - Isolated behind `ComputeExecutor` trait (never referenced by core orchestrator); adds region-aware SigV4 signing (env or container/IMDSv2 creds), `launch_type` / `capacity_provider_strategy`, `subnets`/`security_groups`/`assign_public_ip`, resource overrides, and `clientToken` idempotency.

- [ ] **Step 1: Write failing tests**
  - `k8s_job_manifest_includes_secrets_limits_scratch_and_treats_409_as_ok`
  - `ecs_sigv4_signs_runtask_with_spot_strategy_vpc_network_and_client_token`
  - `worker_http_callback_rejects_expired_or_tampered_job_token_401_and_accepts_valid_200`
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-worker ecs_sigv4_` (FAIL expected).
- [ ] **Step 3: Implement upgraded `KubernetesJobExecutor`, SigV4 `EcsTaskExecutor`, `SignedExecutionEnvelope`, `internal_workers.rs` routes, and `ServerMode::WorkerHttp`**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-core -p stream-worker -p stream-api -p stream-server` PASS.

---

### Task 4: Worker 100GB Scratch Disk Guard, Zombie FFmpeg Kill & Spot/`SIGTERM` Lease Release
**Files:**
- Modify: `crates/stream-worker/src/disk.rs`, `crates/stream-worker/src/orchestrator.rs`
- Modify: `crates/stream-media/src/ffmpeg.rs`, `crates/stream-media/src/shaka.rs`

**Exact Interfaces:**
- `StagingDiskProbe` (`disk.rs`): `has_headroom_for_job(path: &Path, expected_source_bytes: u64, headroom_bytes: u64) -> CoreResult<bool>` requiring `(expected_source_bytes * 5 / 2) + headroom_bytes <= free_bytes(path)` (covers raw + 1.5x encoded CMAF output + safety margin).
- On `disk` insufficient -> release claimed job cleanly without incrementing `attempts` or failing video (sleep/backoff before next poll).
- On `SIGTERM` / `CancellationToken::cancelled()` -> `JobQueue::release_job_lease(job_id, worker_id)` immediately sets `status = 'queued', lease_owner = NULL, lease_expires_at = NULL`, and kills child process group (`libc::killpg` + `Command::kill_on_drop(true)`).

- [ ] **Step 1: Write failing tests** -> `preflight_disk_probe_defers_job_exceeding_free_space`, `worker_sigterm_releases_job_lease_to_queued`.
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-worker preflight_disk_` (FAIL expected).
- [ ] **Step 3: Implement preflight disk guard, graceful lease release on `SIGTERM`, and Unix process-group cleanup on FFmpeg/Shaka**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-worker -p stream-media` PASS.

**Phase 1 Review & Gate:**
- [ ] `cargo test -p stream-core -p stream-metadata -p stream-storage -p stream-worker -p stream-media -p stream-server` (0 failures, 0 skipped).
- [ ] Review diff for: SigV4 ECS header/canonicalization correctness, SSRF metadata block completeness, K8s secret redaction, no zombie FFmpeg processes.

---

## Phase 2: Reconnect-Resumable 100GB Uploads, 2-Day Archive GC & Proper Deletion Sub-Service

### Task 5: Content-Fingerprint Upload Deduplication & Auto-Resume (TUS + Multipart)
**Files:**
- Create: `crates/stream-metadata/migrations/0014_upload_resumption_and_deletion.sql`
- Create: `crates/stream-metadata/migrations_postgres/0014_upload_resumption_and_deletion.sql`
- Modify: `crates/stream-core/src/domain.rs`, `crates/stream-core/src/ports.rs`, `crates/stream-metadata/src/lib.rs`, `crates/stream-metadata/src/postgres.rs`
- Modify: `crates/stream-api/src/routes/uploads.rs`, `web/app.js`

**Exact DB Migration (`0014` SQLite & Postgres):**
```sql
ALTER TABLE upload_sessions ADD COLUMN upload_fingerprint TEXT;
ALTER TABLE upload_sessions ADD COLUMN expires_at TEXT; -- TIMESTAMPTZ in Postgres
ALTER TABLE upload_sessions ADD COLUMN last_activity_at TEXT;
ALTER TABLE upload_sessions ADD COLUMN multipart_upload_id TEXT;
ALTER TABLE upload_sessions ADD COLUMN upload_strategy TEXT NOT NULL DEFAULT 'tus';

CREATE INDEX IF NOT EXISTS idx_upload_resumption_lookup
  ON upload_sessions(tenant_id, upload_fingerprint, total_bytes, status)
  WHERE upload_fingerprint IS NOT NULL;

-- Track durable video deletions in Phase 2 Task 7:
CREATE TABLE IF NOT EXISTS deletion_jobs (
  id TEXT PRIMARY KEY,
  video_id TEXT NOT NULL UNIQUE,
  tenant_id TEXT,
  storage_location TEXT NOT NULL,
  upload_id TEXT,
  multipart_upload_id TEXT,
  status TEXT NOT NULL DEFAULT 'pending', -- pending | processing | completed | failed
  attempts INTEGER NOT NULL DEFAULT 0,
  next_retry_at TEXT NOT NULL,
  last_error TEXT,
  reclaimed_bytes BIGINT NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
```
**Exact API Contract (`POST /v1/videos`):**
- Request fields: `title`, `filename`, `size_bytes: Option<u64>`, `upload_fingerprint: Option<String>`, `upload_strategy: Option<"tus" | "presigned" | "multipart_presigned">`, `storage_target: Option<String>`.
- Also honor `Idempotency-Key` / `Upload-Length` / `Upload-Defer-Length: 1` headers.
- For `tus` without `Upload-Length`, `size_bytes`, or `Upload-Defer-Length: 1` -> `400 Validation`.
- When `upload_fingerprint` (or `Idempotency-Key`) matches an existing active session (`tenant_id` matches, `total_bytes` matches, `status IN ('created','uploading')`, `expires_at > now`):
  - Extend `expires_at = now + upload_retention_secs` (default `172800s` = 2 days).
  - Return `CreateVideoResponse { video_id, upload_id, upload_url, upload_method, storage_location, resumed: true, upload_offset, uploaded_parts, recommended_chunk_bytes }`.
- In `web/app.js`: `computeFileFingerprint(file)` hashes `filename + file.size + first 1 MiB + last 1 MiB` via `crypto.subtle.digest('SHA-256', ...)` in <15ms even for a 100 GB file, sends `upload_fingerprint`, and automatically skips already-uploaded bytes/parts if `resumed === true`!

- [ ] **Step 1: Write failing tests**
  - `reuploading_same_fingerprint_resumes_at_exact_offset`
  - `resumption_ignores_different_tenant_or_expired_session`
  - `create_tus_without_length_or_defer_returns_400`
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-api reuploading_same_fingerprint` (FAIL expected).
- [ ] **Step 3: Implement SQLite+Postgres migration `0014`, `MetadataStore::find_resumable_upload` / `touch_upload_activity`, `uploads.rs` deduplication + length check, and `web/app.js` fast file fingerprinting**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-core -p stream-metadata -p stream-api` PASS.

---

### Task 6: Vendor-Neutral 100GB+ Direct Chunked/Multipart Uploads (`multipart_presigned`)
**Files:**
- Modify: `crates/stream-core/src/ports.rs` (`MultipartStorage` trait with generic `MultipartInit`, `SignedPartTarget { part_number, method, url, headers }`, `CompletedUploadPart` — no vendor-specific types in `stream-core`!)
- Modify: `crates/stream-storage/src/factory.rs`, `crates/stream-storage/src/lib.rs`, `crates/stream-storage/src/upload.rs`
- Modify: `crates/stream-api/src/routes/uploads.rs`

**Vendor-Agnostic Multipart Provider Mapping (behind single `MultipartStorage` trait & identical API):**
- **S3-Compatible (`s3`, `r2`, MinIO, Ceph, B2, Spaces):** SigV4 `POST ?uploads` / `PUT ?partNumber&uploadId` / `POST ?uploadId` (`<CompleteMultipartUpload>` XML with sanitized ETag) / `DELETE ?uploadId`.
- **Google Cloud Storage (`gcs`):** GCS XML Multipart or JSON Resumable session upload URI (`Content-Range` per part) + abort on expiry.
- **Azure Blob (`azblob`):** Azure `Put Block` (`comp=block&blockid=base64`) SAS part URLs + `Put Block List` (`comp=blocklist`) completion.
- **LocalFS / POSIX (`local`):** Chunked write/append to `/v1/uploads/{id}` fallback cleanly if `multipart_presigned` requested on non-presignable local disk (or explicit capability check in response).
- Routes:
  - `POST /v1/uploads/{upload_id}/parts`: body `{ part_numbers: Vec<u32> }` -> returns `{ upload_id, urls: [{ part_number, method, url, headers, expires_at }] }` (skipping already-completed parts on resume).
  - `POST /v1/uploads/{upload_id}/complete`: accepts `{ parts: [{ part_number, etag, size_bytes }] }`, persists parts, commits via `MultipartStorage::complete_multipart_upload`, queues transcode.

- [ ] **Step 1: Write failing tests** -> `s3_presign_upload_part_includes_canonical_part_number_and_upload_id`, `complete_multipart_xml_sanitizes_etag_and_enforces_part_order`, `multipart_resume_skips_completed_parts`.
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-storage s3_presign_upload_part` (FAIL expected).
- [ ] **Step 3: Implement S3 SigV4 multipart methods + `/v1/uploads/{id}/parts` & `/complete`**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-storage -p stream-api` PASS.

---

### Task 7: 48-Hour Staged Archive GC & Dedicated `VideoDeletionSubService`
**Files:**
- Modify: `crates/stream-core/src/domain.rs` (`VideoStatus::Deleting`), `crates/stream-core/src/ports.rs` (`DeletionCoordinator`)
- Modify: `crates/stream-metadata/src/lib.rs`, `crates/stream-metadata/src/postgres.rs`
- Create: `crates/stream-worker/src/deletion.rs`
- Modify: `crates/stream-worker/src/orchestrator.rs`, `crates/stream-api/src/routes/videos.rs:280-352`

**Exact Behavior:**
1. **48-Hour Archive GC:** Reaper queries incomplete uploads where `expires_at <= NOW()` (default `last_activity_at + 172800s`). If `multipart_upload_id` exists, calls `storage.abort_multipart_upload(...)` first; then `storage.delete_prefix(uploads/{id}/)`; then `mark_upload_expired`. Files re-uploaded *before* 48h keep all staged parts intact!
2. **`VideoDeletionSubService` (`crates/stream-worker/src/deletion.rs`):**
   - `DELETE /v1/videos/{id}` inside a DB transaction: validates ownership -> transitions video `-> VideoStatus::Deleting` -> cancels active transcode jobs -> inserts `deletion_jobs` outbox row -> invalidates `ready_cache`/`manifest_cache` + publishes `VideoCancelled` + `VideoInvalidated` -> returns `204 No Content`.
   - Any incoming `GET /streams/{id}/*` checks `status == VideoStatus::Deleting || VideoStatus::Deleted` -> `404 Not Found`.
   - Worker deletion loop claims `deletion_jobs` where `status = 'pending' AND next_retry_at <= NOW()`:
     - Aborts open `multipart_upload_id` if present.
     - Lists & batch-deletes `videos/{id}/` and `uploads/{upload_id}/` in chunks of `deletion_batch_size` (`1000`).
     - On partial S3 failure: increments `attempts`, schedules exponential backoff `next_retry_at = now + min(2^attempts * 5s, 3600s)`, leaves job recoverable.
     - On success: transitions `deletion_jobs -> 'completed'`, transitions `videos -> VideoStatus::Deleted`, emits `stream_deleted_bytes_reclaimed_total` + audit event.

- [ ] **Step 1: Write failing tests**
  - `incomplete_upload_survives_before_48h_and_is_reaped_after_48h`
  - `delete_video_tombstones_immediately_and_blocks_streams_404`
  - `deletion_subservice_retries_transient_s3_failure_until_clean_purge`
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-worker deletion_subservice_` (FAIL expected).
- [ ] **Step 3: Implement `VideoStatus::Deleting`, `DeletionCoordinator`, `deletion.rs` worker loop, and non-blocking `DELETE /v1/videos/{id}`**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-core -p stream-metadata -p stream-storage -p stream-api -p stream-worker` PASS.

**Phase 2 Review & Gate:**
- [ ] `cargo test -p stream-core -p stream-metadata -p stream-storage -p stream-api -p stream-worker` (0 failures).
- [ ] Review diff for: tenant isolation on fingerprint match, 64-bit math for 100GB+ uploads, atomic transaction on tombstone + outbox insert, S3 abort cleanup.

---

## Phase 3: YouTube-Grade ABR Streaming Engine, Zero-Lockout Security & Edge Scale

### Task 8: YouTube-Grade Client ABR Algorithm + Packaging/Direct-URI Optimization
**Files:**
- Modify: `crates/stream-api/src/routes/videos.rs` (add `GET /v1/videos/{id}/abr-config` exposing `AbrPlayerPolicySpec`)
- Modify: `crates/stream-api/src/routes/streams.rs` (`rewrite_media_playlist_m3u8` option for direct segment URIs when `AbrPlayerPolicySpec.direct_segment_uris == true` + `public_base_url` is set)
- Modify: `crates/stream-api/src/routes/mod.rs` (add `Timing-Allow-Origin: *` on `/streams/*`)
- Create: `web/abr-engine.js` (pure, testable ES module imported by `web/app.js`)
- Modify: `web/app.js` (use `LatencyAwareAbrLoader` + `YouTubeAbrEstimator`)
- Test: `web/abr-engine.test.mjs` (Node built-in `node --test` suite) + Rust unit tests in `crates/stream-api/src/routes/streams.rs`

**Exact YouTube-Grade ABR Algorithm (`web/abr-engine.js`):**
1. **`LatencyAwareAbrLoader` (Eliminates `307` Redirect & TLS TTFB Poisoning):**
   - Replaces default `hls.js` XHR loader. Uses `fetch(context.url, { headers, signal, mode: 'cors' })`.
   - Records `tRequest = performance.now()` -> waits for headers -> reads first non-empty chunk via `res.body.getReader()` recording `tFirstByte = performance.now()` -> reads remaining chunks tracking `tDone`.
   - Reports `stats.loading = { start: tRequest, first: tFirstByte, end: tDone }`, AND passes true payload transfer duration `transferMs = Math.max(tDone - tFirstByte, 1)` directly to `YouTubeAbrEstimator` so a 250ms control-plane `307` redirect RTT NEVER shrinks estimated speed!
2. **`YouTubeAbrEstimator` (Dual-Timescale + Outlier-Trimmed + Buffer-Aware Hysteresis):**
   - **Ignore latency-bound chunks:** Samples with `bytes < minPayloadSampleBytes` (default `64 KB`, e.g., init `moov` boxes or tiny playlists) do NOT enter the bandwidth estimator.
   - **Sliding window (`N = 8` samples) + trimmed EWMA:** Rejects bottom/top 15% outliers (single GC pause or burst cache hit doesn't flip quality), computes `bwFast` (`halfLife = 2.0s`) and `bwSlow` (`halfLife = 7.0s`). Effective bandwidth = `strategy === 'aggressive' ? bwFast : min(bwFast, bwSlow)` (upshift uses `bwFast * 0.85` when buffer >= `minBufferSecs`; downshift only triggers if **both** `effectiveBw < currentRungBitrate * 0.90` AND `bufferSec < minBufferSecs`, or urgent panic when `bufferSec < 3.0s`).
   - **Cold-start seeding:** Seeds initial estimate from `max(persistedEwma, navigator.connection?.downlink * 1_000_000 * 0.75, policy.defaultBandwidthBps)` so fast connections start directly on `720p`/`1080p` from segment #1 instead of locking at `360p`.
3. **Optional Direct CDN Segment Playlists (`direct_segment_uris`):**
   - When enabled via `RuntimePolicy` + `public_base_url`, media playlists rewrite segment URIs directly to edge/CDN or presigned S3 URLs, eliminating per-segment `307` round-trips entirely.

- [ ] **Step 1: Write failing tests**
  - Node tests (`web/abr-engine.test.mjs`): `ignores_307_ttfb_on_fast_connection`, `ignores_init_segments_below_64kb`, `avoids_oscillation_and_keeps_1080p_with_healthy_buffer`.
  - Rust test: `direct_segment_uris_rewrites_media_playlist_to_cdn_url`.
- [ ] **Step 2: Run failing tests** -> `node --test web/abr-engine.test.mjs` (FAIL expected).
- [ ] **Step 3: Implement `web/abr-engine.js`, wire into `web/app.js`, add `/v1/videos/{id}/abr-config`, `Timing-Allow-Origin: *`, and direct playlist rewrite**.
- [ ] **Step 4: Verify** -> `node --test web/abr-engine.test.mjs` and `cargo test -p stream-api` PASS.

---

### Task 9: Zero-Lockout `:9090` Admin Auth, `/admin` Redirect & Dynamic Security Headers
**Files:**
- Modify: `crates/stream-api/src/state.rs:208-355`, `crates/stream-api/src/routes/admin_ops.rs:47-220`
- Modify: `crates/stream-api/src/routes/mod.rs:150-220`, `web/admin/index.html`

- [ ] **Step 1: Write failing tests**
  - `admin_overview_accepts_bootstrap_token_when_api_key_mode_enabled`
  - `public_router_returns_404_for_admin_even_with_bootstrap_token`
  - `admin_without_trailing_slash_redirects_308_relative`
  - `security_headers_emit_nosniff_xfo_csp_with_storage_origins_and_conditional_hsts`
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-api security_headers_` (FAIL expected).
- [ ] **Step 3: Implement `authorize_admin_or_request`, `/admin` -> `308 /admin/`, root-relative admin asset paths, and `security_headers_middleware`**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-api` PASS.

---

### Task 10: Singleflight Manifest Caching, Instant Key Revocation & S3 Host-Signing
**Files:**
- Modify: `crates/stream-core/src/ports.rs` (`ClusterEvent::ApiKeyRevoked { key_id }`), `crates/stream-metadata/src/control_bus.rs`
- Modify: `crates/stream-api/src/auth.rs`, `crates/stream-api/src/routes/streams.rs`, `crates/stream-api/src/cache.rs`
- Modify: `crates/stream-storage/src/factory.rs`, `crates/stream-storage/src/lib.rs`, `crates/stream-storage/src/playback_probe.rs`

- [ ] **Step 1: Write failing tests**
  - `singleflight_manifest_fetch_hits_storage_once_across_50_concurrent_requests`
  - `singleflight_error_does_not_poison_subsequent_retry`
  - `control_bus_revoked_key_evicts_auth_cache_immediately`
  - `presign_get_uses_public_base_url_host_when_configured`
- [ ] **Step 2: Run failing tests** -> `cargo test -p stream-api singleflight_` (FAIL expected).
- [ ] **Step 3: Implement singleflight manifest coalescing (`tokio::sync::OnceCell`), `ClusterEvent::ApiKeyRevoked` broadcast/handler, and public-host SigV4 signing mode + `verify-playback` diagnostics**.
- [ ] **Step 4: Verify** -> `cargo test -p stream-core -p stream-storage -p stream-metadata -p stream-api` PASS.

**Phase 3 Review & Gate:**
- [ ] `cargo test -p stream-core -p stream-storage -p stream-metadata -p stream-api` + `node --test web/abr-engine.test.mjs`.
- [ ] Review diff: CSP origin sanitization against CRLF/header injection, non-poisoning singleflight, DB-less token expiration invariants.

---

## Phase 4: On-Demand Prometheus + Grafana Stack, `streamctl` Blueprints & Universal Docs

### Task 11: Expanded Production Prometheus Metrics & Optional Worker `/metrics`
**Files:**
- Modify: `crates/stream-core/src/ports.rs`, `crates/stream-api/src/metrics.rs`
- Modify: `crates/stream-worker/src/orchestrator.rs`, `crates/stream-worker/src/deletion.rs`, `crates/stream-server/src/lib.rs`
- [ ] Add counters/gauges/histograms: `stream_upload_resumptions_total`, `stream_upload_resumed_bytes_saved_total`, `stream_expired_uploads_reaped_total`, `stream_deletions_pending`, `stream_deletions_completed_total`, `stream_deletions_failed_total`, `stream_deleted_bytes_reclaimed_total`, `stream_manifest_cache_hits_total`, `stream_manifest_singleflight_coalesced_total`, `stream_worker_jobs_active`, `stream_worker_disk_deferrals_total`, `stream_transcode_duration_seconds`.
- [ ] Add optional `observability.worker_metrics_listen_addr` HTTP `/metrics` endpoint in `worker` mode.
- [ ] Test: `prometheus_metrics_render_resumption_deletion_cache_and_worker_series` -> PASS.

### Task 12: On-Demand Prometheus + Grafana Provisioning & Multi-Infra `streamctl` Blueprints
**Files:**
- Modify: `crates/stream-core/src/manifest.rs` (`ObservabilitySpec`), `crates/stream-ctl/src/cli.rs`, `crates/stream-ctl/src/commands/blueprint.rs`, `crates/stream-api/src/routes/blueprints.rs`, `crates/stream-api/src/routes/auth_admin.rs`
- [ ] Add `streamctl blueprint observability --target <compose|k8s>` generating `prometheus.yml` / K8s `ServiceMonitor`, `docker-compose.observability.yml` / K8s manifests, Prometheus datasource YAML, and **2 ready-to-import Grafana JSON dashboards** (`control-plane-abr-delivery.json` & `workers-uploads-deletion-cost.json`).
- [ ] Add `streamctl blueprint storage-profile` & multi-infra stack blueprints (`ec2-ecs`, `eks-multi-cluster`, `ec2-lambda-http`, `ec2-compose`); emit `secret` alongside `key` in `auth keys create -o json`.
- [ ] Test: `blueprint_observability_and_multi_infra_generate_valid_yaml_and_grafana_json` -> PASS.

### Task 13: Client Production Documentation
**Files:**
- Modify: `docs/USAGE.md`, `docs/STREAMCTL_CLI_GUIDE.md`
- Create: `docs/DEPLOYMENT_RECIPES.md`, `docs/MANIFEST_REFERENCE.md`
- [ ] Complete client manuals covering every infra combination (`EC2+EC2`, `EC2+ECS [Fargate/Spot]`, `EKS+EKS`, `EC2+Functions [Lambda/Cloud Run worker-http]`), declarative manifests, 48h upload resumption + `multipart_presigned` SDK guide, video deletion sub-service, ABR player policy, security headers, and on-demand Prometheus + Grafana.

**Phase 4 Review & Gate:**
- [ ] `cargo test --workspace` + YAML/JSON syntax validation across all generated blueprints & Grafana dashboards.

---

## Phase 5: Container Builds, Cross-Infra E2E Smoke Verification & Whole-Branch Senior Review

- [ ] **Step 1: Build `control-plane` & `worker` container images** (`docker build`), verify `--mode api`, `--mode worker`, `--mode worker-once`, and `--mode worker-http` entrypoints.
- [ ] **Step 2: Live End-to-End Verification Matrix:**
  1. Delayed Postgres boot -> clean retry backoff, 0 restarts.
  2. `api_key` mode -> `:8080/admin/` = `404`, `:9090/admin` = `308 -> /admin/`, `:9090/admin/` signs in with `admin_bootstrap_token`, dynamic CSP + XFO + conditional HSTS verified.
  3. Interruption resume -> upload 50%, abort, re-upload same file -> resumes at 50% automatically; simulate 48h expiry -> reaper purges chunks & aborts S3 multipart; verify `multipart_presigned` direct MinIO upload E2E.
  4. Playback ABR E2E -> verify `LatencyAwareAbrLoader` ignores redirect TTFB & `<64 KB` chunks and locks top rendition cleanly.
  5. `DELETE /v1/videos/{id}` -> instant `404` on `/streams/*`, `VideoDeletionSubService` cleans MinIO bucket completely.
  6. On-demand Prometheus + Grafana stack -> live metrics scraped from `:9090/metrics` and worker `/metrics`, dashboards validated.
- [ ] **Step 3: Whole-Branch Senior Code Review Gate:** Full audit of diff across SOLID modularity, security, concurrency, memory/disk bounds, and doc parity before publishing updated multi-arch images to GHCR.
