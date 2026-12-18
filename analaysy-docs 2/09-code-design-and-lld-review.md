# 09 — Code Design & Low-Level Design (LLD) Principles Review

Audited across all 11 Rust crates (~96.5k LOC `src/`, ~149k total Rust LOC) and `web/*` (~10k LOC) at commit `fbd28b7`.

## 1. SOLID & Architectural Boundary Assessment

### Interface Segregation Principle (ISP) Violations — God Traits
1. **`MetadataStore` (`crates/stream-core/src/ports.rs:548-1348`):** An ~800-line trait with **65+ methods** spanning 12+ unrelated bounded contexts (videos, uploads, idempotency, webhook outbox, audit logs, storage profiles, manifests, runtime policies, admin views, API keys, auth policy, deletion outbox, worker heartbeats, execution logs, stage timings, leader election, tenant quotas, and leased finalization).
   - **Remediation:** Decompose into focused port traits (`VideoRepository`, `UploadSessionStore`, `IdempotencyStore`, `WebhookOutboxStore`, `AuditLogStore`, `DeletionQueueStore`, `ControlPlaneConfigStore`, `TenantQuotaStore`, `LeaderElectionStore`, `WorkerTelemetryStore`) composed via a supertrait only where needed.
2. **`StorageBackend` (`ports.rs:397-544`):** Conflates core object I/O with TUS resumable chunks, S3/AzBlob multipart presigning, presigned URL generation, and staging GC. Split optional capabilities (`MultipartUploadStorage`, `PresignedUrlStorage`, `StagingGarbageCollector`).

### Dependency Inversion (DIP) & Open/Closed (OCP) Violations
- **`StorageResolver` vendor leakage (`ports.rs:1948-2029`):** Embeds Cloudflare R2-specific CRUD methods (`test_r2_connection`, `configure_r2`, `clear_r2` at `2005-2023`) directly into the core storage abstraction. Move legacy R2 compatibility behind an adapter trait or deprecate in favor of generic `StorageProfileRegistry`.
- **Runtime downcasting (`as_any`):** `AuthPolicy::as_any` (`ports.rs:1579-1581`) and `ManifestCache::as_any` (`ports.rs:1690-1692`) couple callers to concrete implementations via `&dyn Any`, violating LSP/DIP. Replace with typed capability accessors (as `StorageResolver::as_profile_registry` already does at `ports.rs:1973`).

### Dangerous Silent Fail-Open Trait Defaults (`ports.rs`)
Over 20 default trait methods return `Ok(...)` while silently skipping security, quota, fencing, or atomicity invariants:
- `StorageResolver::resolve_for_tenant` (`1956-1962`) ignores `_tenant_id` (fail-open tenant bypass).
- `MetadataStore::check_and_reserve_tenant_quota` (`1318-1331`) and `record_upload_chunk_with_quota_check` (`663-673`) silently skip quota checks.
- `MetadataStore::record_audit_event` (`759-761`) silently drops audit logs; `get/put_idempotency_record` (`691-700`) silently disable idempotency.
- `MetadataStore::transition_video_status_with_outbox` (`583-597`) is non-atomic; `*_deletion_job_fenced` (`1051-1113`) drops `_expected_attempts` fencing; `try_acquire_maintenance_leader` (`1261-1266`) returns `Ok(None)`.
- `StorageBackend::cleanup_stale_staging_excluding` (`531-537`) ignores `_protected_prefixes`; `append_upload_chunk_with_token` (`430-438`) ignores `_writer_token`.
- `JobQueue::release_lease` / `fail_with_options` / `heartbeat_checked` (`1410-1444`) silently drop lease release, retryability, and cancellation checks.
- **Remediation:** Remove fail-open defaults; either make methods required or return `Err(CoreError::Unsupported(...))` so unimplemented backends fail closed at compile time or startup.

### Error Taxonomy & Domain Invariants (`error.rs`, `domain.rs`, `ports.rs`)
- **`CoreError` (`error.rs:7-50`):** Every variant holds a flat `String` (losing `#[source]` chains and SQLSTATE codes). Missing `Unsupported` (causes 501 capability gaps to be misreported as `400 Bad Request` via `CoreError::Validation` at `ports.rs:513, 788, ...`), `RateLimited`, and `Internal` variants.
- **Unenforced domain invariants (`domain.rs:190-214, 426-453, 760, 1961-1981`):** `VideoAsset` exposes raw `pub` fields (`status`, unclamped `progress_pct`); `VideoStatus::can_transition_to` allows jumping directly to `Deleted` bypassing `Deleting`; `WorkerJobManifest::parsed_job_kind()` silently defaults unknown/corrupted strings to `DistributedJobKind::Full` instead of returning an error.
- **Default drift (`domain.rs:1876-1902` vs `config.rs:733-765`):** `WorkerTranscodeOptions::default()` drifts from `TranscoderConfig::default()` (`segment_duration_secs` `4` vs `2`, `probe_timeout_secs` `30` vs `60`, `transcode_timeout_secs` `3600` vs `7200`).
- **Glob re-exports (`stream-core/src/lib.rs:11-17`):** `pub use *` across all 7 modules pollutes crate root namespace.

## 2. Structural Duplication & Monolithic Files

### Severe Cross-Crate & Backend Duplication
1. **SQLite vs. Postgres (~14,700 LOC duplicated):** `stream-metadata/src/lib.rs` (6,230 LOC) vs `postgres.rs` (5,544 LOC) and `stream-queue/src/lib.rs` (1,448 LOC) vs `postgres.rs` (1,471 LOC) duplicate business rules, state transitions, and row mapping—causing real drift (SQLite `0020` missing `ORDER BY`, duplicated `ImmediateTx` with identical commit leak, duplicated `is_pg_transient_core_err`).
2. **`aws_creds.rs` copy-paste fork (~870 LOC):** `crates/stream-worker/src/dispatch/aws_creds.rs` is a fork of `crates/stream-storage/src/aws_creds.rs` that already drifted—**missing `Zeroize` + `Drop` on `ResolvedAwsCredentials`** (`23-43`). Delete the worker copy and share `stream-storage::aws_creds` (or extract a tiny `stream-aws-auth` crate).
3. **Hand-rolled RESP2 client (`stream-queue/src/broker.rs:85-952`):** ~860 lines of custom TCP/TLS RESP2 framing instead of `fred` / `redis::aio::ConnectionManager`, directly causing the `read_conn` contention and `tokio::select!` teardown bugs.

### Monolithic Files Requiring Decomposition
| File | LOC | Mixed Responsibilities |
| --- | --- | --- |
| `web/app.js` | 3,710 | Auth, upload orchestration, player setup, ABR, diagnostics, DOM rendering |
| `crates/stream-api/src/routes/internal_workers.rs` | 3,429 | Worker auth, lease verification, presigning, fanout, cleanup, `/invoke` router |
| `crates/stream-server/src/lib.rs` | 3,008 | CLI/mode bootstrap, DB/storage/queue wiring, watchdogs, healthcheck |
| `crates/stream-worker/src/media_runner.rs` | 2,956 | Polling loop, heartbeat guard, single/chunk/stitch pipelines, cleanup |
| `crates/stream-api/src/routes/blueprints.rs` | 2,613 | Infrastructure YAML/Compose/K8s/ECS template generation |
| `crates/stream-api/src/routes/uploads.rs` | 2,516 | TUS, single-PUT, multipart, progress, quota reservation, assembly |
| `crates/stream-worker/src/control_client.rs` | 2,474 | Direct-SQL worker client, HTTP object transfer, partial upload cleanup |
| `crates/stream-media/src/transcoder.rs` | 2,463 | Capability probing, filtergraph builder, encoder args, chunked & remux flows |
| `crates/stream-playback-api/src/routes.rs` | 2,250 | Playback auth, cookies, manifest/MPD/VTT rewriting, byte ranges, ABR config |
| `crates/stream-api/src/routes/manifest.rs` | 1,882 | Apply, batch, diff, rollback, compensation, cluster event broadcast |

Decomposing HTTP handlers into thin transport adapters delegating to dedicated domain services (`UploadService`, `WorkerLeaseService`, `ManifestApplyService`) would have prevented the `cleanup_worker_job` lease-discard bug, the `complete_upload` 409 wedge, and the `manifest.rs` broadcast-before-persist bug.

## 3. Low-Level Runtime & Async Hygiene Bugs

1. **POSIX `statvfs` Free-Space Over-Reporting (`stream-core/src/ports.rs:2135-2216`):**
   - `OsStagingDiskProbe` computes `let block_size = (stat.f_frsize as u64).max(stat.f_bsize as u64);` (`2164, 2194`). POSIX specifies that `f_blocks` and `f_bavail` are in units of `f_frsize` (fundamental fragment size), not `f_bsize` (preferred I/O size). On NFS/FUSE/tmpfs mounts where `f_bsize > f_frsize`, this overestimates free disk by `f_bsize / f_frsize`, defeating disk-pressure guards. Use `if stat.f_frsize > 0 { stat.f_frsize } else { stat.f_bsize }`.
   - Also swallows `statvfs` errors in `total_bytes` as `Ok(0)` (`2190-2192`) and falls back to `Path::new(".")` (`2207-2216`), which may be on a different mount.
2. **Synchronous `std::fs` / `statvfs` on Tokio Async Worker Threads:**
   - Blocking calls run directly on async executors in `process.rs:137-191`, `packager.rs:736-839, 1161`, `transcoder.rs:540` (`ChunksDirGuard::drop` deleting GBs via `std::fs::remove_dir_all`), `splitter.rs:276`, `media_runner.rs:743-750, 825, 2651-2656, 2763` (`TempDirGuard::drop`), and `adapters/kubernetes.rs:213, 694`.
   - **Remediation:** Move file/directory I/O and recursive cleanup onto `tokio::task::spawn_blocking`.
3. **CPU Thread Oversubscription (`stream-media/src/transcoder.rs:1622-1630`):**
   - `resolve_per_chunk_threads(explicit_threads, max_parallel)` returns `explicit_threads` verbatim without dividing by `max_parallel` when `> 0`, and ignores `max_concurrent_jobs` and multi-rung fan-out inside a single `ffmpeg` process—severely oversubscribing CPU cores and degrading tail latency.
4. **Lock-Poisoning Panics (`http_control_client.rs:275`, `control_client.rs:948-979`, `aws_creds.rs:104-106`, `webhook.rs:57, 68`):**
   - Replace `.lock().expect(...)` and runtime `.expect(...)` constructors with fallible error handling or `parking_lot::Mutex` / poisoned-lock recovery.
5. **Missing `spawn_api_stale_job_watchdog` in `ServerMode::All` (`stream-server/src/lib.rs:1089-1124`):**
   - Single-binary deployments never run stale-job recovery or quota reconciliation.
