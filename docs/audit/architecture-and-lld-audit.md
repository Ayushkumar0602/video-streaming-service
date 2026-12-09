# Architecture & Low-Level Design (LLD) Audit

> **Status: HISTORICAL AUDIT — SUPERSEDED (2026-11-29).** Claims below (such as hardcoded `AllowAllAuthPolicy`, missing Postgres support, missing presigned multipart, and unencrypted `r2-runtime.json`) reflect an earlier milestone and no longer describe the current codebase. For current behavior, see [`usage-docs/README.md`](../../usage-docs/README.md) and [`docs/superpowers/specs/2026-12-06-three-plane-production-architecture-design.md`](../superpowers/specs/2026-12-06-three-plane-production-architecture-design.md).

> **Scope:** Deep code-level audit of `stream-core`, `stream-storage`, `stream-metadata`, `stream-queue`, `stream-media`, `stream-worker`, `stream-api`, `stream-server`, and `web/` against **high-scale production reliability**, **resource efficiency**, and **SOLID / LLD cleanliness**.

---

## 1. Executive Summary

### What Already Works Well
- **Clean Hexagonal / Ports-and-Adapters Core (`stream-core`):** Business entities, `StorageKeys` traversal guards, `VideoStatus` state machine, and trait ports (`StorageBackend`, `MetadataStore`, `JobQueue`, `TranscodeEngine`, `Packager`, `AuthPolicy`, `ManifestCache`, `DiagnosticsLogStore`) are cleanly decoupled from SQLite/OpenDAL/Axum/FFmpeg.
- **Strong Local Single-Node Media Pipeline:** Single-decode multi-rung FFmpeg filtergraph (`build_ffmpeg_args`), `2s` GOP-aligned `SingleFileByteRange` CMAF packaging (`#EXT-X-BYTERANGE` + DASH `SegmentBase`), bounded LRU `ManifestCache`, selective `gzip`/`br` compression, `ETag`/`304`, and `206 Partial Content` streaming work cohesively for single-server workloads.
- **Safety Invariants:** Strict path traversal validation (`StorageKeys`), active cancellation checks inside workers, RAII staging cleanup (`TempDirGuard`), and optimistic high-start client ABR with mid-fragment bottleneck guard.

### Where the Architecture Breaks as Traffic & Video Sizes Grow
1. **S3 Chunked Upload O(N²) Storm + 2x Synchronous Finalize Copy:** Switching `storage.backend = "s3"` triggers `N*(N+1)/2` `LIST`/`STAT` calls during `tus` chunking and re-downloads + re-uploads the entire multi-GB raw video inside the final `PATCH`/`PUT` HTTP request.
2. **Database Query on Every Single Video Segment (`ensure_video_ready`):** `GET /streams/{id}/{*path}` queries `metadata.get_video(id)` on **every** `.m4s` chunk, `media.mp4` byte-range slice, and thumbnail even when the video is immutable `Ready` VOD.
3. **Process-Local State Across API & Worker:** `UploadLockRegistry`, `CancellationRegistry`, `BoundedManifestCache`, and `RingDiagnosticsLogStore` live in process memory—breaking correctness and cancellation once you scale past 1 API pod + 1 Worker pod.
4. **SQLite Write-Lock Contention:** Every idle worker poll opens a SQLite `BEGIN IMMEDIATE` write transaction, competing with upload offset writes, heartbeat renewals, and progress updates.
5. **Security & Isolation Gaps:** `AllowAllAuthPolicy` is hardcoded in `stream-server`; `tenant_id` is stored in DB but never checked on reads, deletes, or stream playback.

---

## 2. End-to-End Flows & Scaling Hotspots

```mermaid
flowchart LR
    U[Client Upload] -->|"PATCH/PUT (sync finalize_s3)"| API[stream-api]
    API -->|"1. In-memory UploadLock"| ST["Storage (Local / S3 2x copy)"]
    API -->|"2. Write offset per chunk"| DB[(SQLite Single Writer)]
    W["stream-worker (500ms BEGIN IMMEDIATE poll)"] -->|"3. Read & stage full raw copy"| ST
    W -->|"4. Single FFmpeg process + sequential packager"| TMP[Local Staging Disk]
    W -->|"5. Sequential file upload loop"| ST
    P[Video Player] -->|"6. Every 2s Range hits DB ensure_video_ready"| API
    API -->|"7. Streams segment bytes via API pod"| P
```

Red-flag bottlenecks numbered `1`–`7` above are detailed below with concrete fixes.

---

## 3. Flow-by-Flow Scaling Bottlenecks & Optimized Solutions

### Flow A — Video Upload & Ingestion (`crates/stream-api/src/routes/uploads.rs`, `crates/stream-storage/src/upload.rs`)

| Severity | Current Code & Flaw | Future Scaling Problem | Optimized Solution |
| :--- | :--- | :--- | :--- |
| **CRITICAL** | **`append_s3_chunk` (`upload.rs:459-479`):** Calls `list_s3_parts` + loops calling `op.stat(part)` on *every* prior part per `PATCH`. | A 4 GB file in 8 MiB chunks (`500` chunks) executes **~125,000+ S3 LIST/HEAD calls** for a single upload, throttling API pods and spiking S3 costs. | Read expected offset from `UploadSession.received_bytes` in DB (or atomic DB compare-and-swap) and map chunks directly to **native S3 Multipart `UploadPart`** (`backend_upload_id` + `part_number`). |
| **CRITICAL** | **`finalize_s3_upload` (`upload.rs:522-600`) & synchronous `finalize_or_advance` (`uploads.rs:444`):** Downloads every staged part back to the API pod and re-uploads to `target_key` *inside* the `PATCH`/`PUT` HTTP request. | Doubles S3 egress/ingress, stalls API workers, and triggers **504 Gateway Timeout** on ALB/CloudFront (>60s) for large 2–5 GB uploads. | Use **S3 `CompleteMultipartUpload`** (zero-copy server-side assembly, ~100ms), or issue **presigned S3 Multipart URLs** directly to clients so raw multi-GB video bytes bypass `stream-api` completely. |
| **HIGH** | **`UploadLockRegistry` (`upload.rs:19`):** Process-local `HashMap<String, AsyncMutex>`. Also `put_upload` (`uploads.rs:367`) checks `received_bytes != 0` *before* locking. | Across 2+ API pods, parallel `PATCH`/`DELETE`/`PUT` requests race and corrupt files or orphan staging objects. | Use atomic conditional DB row lease/version updates (`UPDATE upload_sessions SET received_bytes = ? WHERE id = ? AND received_bytes = ?`) or Redis distributed locks. |
| **MEDIUM** | **No abandoned upload reaper & no slow-body idle timeout:** `DefaultBodyLimit::disable()` without per-chunk read timeout, and abandoned `Uploading` sessions never expire. | Stalled clients hold sockets indefinitely; abandoned 1 GB partials leak disk/S3 storage permanently. | Add a background TTL sweeper (`updated_at < now - 24h` -> `abort_upload` + mark failed) and wrap `StreamReader` with an idle chunk read timeout (e.g. `30s`). |

---

### Flow B — Queueing, Workers & Cancellation (`crates/stream-queue/src/lib.rs`, `crates/stream-worker/src/orchestrator.rs`)

| Severity | Current Code & Flaw | Future Scaling Problem | Optimized Solution |
| :--- | :--- | :--- | :--- |
| **HIGH** | **Empty-Queue Write-Lock Polling (`claim_next` in `stream-queue/src/lib.rs:121`):** Opens `BEGIN IMMEDIATE` every `500ms` per worker even when 0 jobs exist. | With multiple worker pods + progress/heartbeat/upload writes, SQLite enters `SQLITE_BUSY` write-lock starvation. | Check with a cheap read (`SELECT EXISTS(...)` or `NOTIFY`/`LISTEN` on Postgres / SQS / NATS JetStream) before opening a write tx, and add exponential idle backoff (`500ms -> 5s`) + jitter. |
| **HIGH** | **Process-Local Cancellation (`CancellationRegistry` in `orchestrator.rs:221`):** `DELETE /v1/videos/{id}` triggers `cancellations.cancel(&id)` only inside local memory. | When running separated `--mode api` and `--mode worker` containers, deleting a processing video does **not** kill remote `ffmpeg` until it finishes and fails at `commit_ready_metadata`. | Poll lightweight DB/Redis cancellation flag during `HeartbeatGuard` (every ~10–20s already running!) or subscribe to a Redis/NATS cancel topic so remote workers kill `ffmpeg` immediately. |
| **MEDIUM** | **Double Local Disk Copy (`stage_source` in `orchestrator.rs:495`):** Copies `raw/source.mp4` into `raw_staging_dir/{job_id}/input.mp4` even when `storage.backend == Local`. | Wastes 2x local SSD space and copies multi-GB files before `ffprobe` starts. | Expose an optional local filesystem path hint (or hardlink when on same volume) when `Local`, falling back to `open_read` stream only for S3. |
| **MEDIUM** | **Sequential Artifact Upload (`upload_artifacts` in `orchestrator.rs:609`):** Loops `for rel_path in files` awaiting `put_stream` one file at a time. | On S3, `MultiSegment` jobs (`500+` `.m4s` files) suffer serialized network RTTs (`500 * 30ms = 15s+` wasted per video). | Upload artifacts concurrently with bounded parallelism (`buffer_unordered(8)`) and upload `master.m3u8` / `manifest.mpd` **last** so partial states are never visible before segments exist. |

---

### Flow C — Media Transcoding & Packaging (`crates/stream-media/src/{transcoder.rs,packager.rs}`)

| Severity | Current Code & Flaw | Future Scaling Problem | Optimized Solution |
| :--- | :--- | :--- | :--- |
| **HIGH** | **Monolithic Whole-File Encode:** One `ffmpeg` command encodes all 4 rungs sequentially on one machine inside `max_concurrent_jobs = 2`. | A 1-hour 4K video locks a worker for ~30+ min; spot eviction loses all progress; `360p`/`720p` cannot play until `1080p` finishes. | Split long videos at GOP keyframes (`> 60s`), fan out chunks across stateless Spot workers via `JobQueue`, and publish Chunk 0 progressively. |
| **MEDIUM** | **Sequential FFmpeg Fallback Packaging (`packager.rs:94-105`):** Loops `for track in &req.tracks` spawning FFmpeg packager processes sequentially. | Unnecessary linear CPU/wall-clock time when `packager` (Shaka) is absent (e.g., macOS / Alpine dev). | Run independent per-track FFmpeg packaging concurrently via `FuturesUnordered` / `JoinSet` capped at track count (or `2–4`). |
| **LOW** | **Hardcoded Codec String (`packager.rs:354`):** `build_hls_master_playlist` writes `CODECS="avc1.640028"` on all fallback rungs (`360p`–`1080p`). | Lower mobile/embedded decoders may misread level `4.0` on `360p` tracks if strictly enforced. | Map codec profile/level per rung (`avc1.42e01e`/`64001e` for 360p/480p, `64001f` for 720p, `640028` for 1080p). |

---

### Flow D — Stream Delivery & Caching (`crates/stream-api/src/routes/streams.rs`, `crates/stream-storage/src/lib.rs`)

| Severity | Current Code & Flaw | Future Scaling Problem | Optimized Solution |
| :--- | :--- | :--- | :--- |
| **CRITICAL** | **DB Query on Every Segment/Range Request (`streams.rs:142`):** `get_stream_artifact` calls `ensure_video_ready` (`metadata.get_video(id)`) on *every* segment, byte-range slice, and thumbnail. | During playback, 1,000 concurrent viewers scrubbing `2s` chunks trigger thousands of redundant DB queries/sec even though `Ready` VOD files are immutable! | Add a small **`ReadyVideoStatusCache`** (positive-cache `(id, status=Ready, manifest_mode=Vod)` with invalidation on `DELETE`) AND offload `/streams/*` directly to CDN (`public_base_url` + signed cookies/URLs) so media bytes bypass Rust pods completely. |
| **HIGH** | **`open_read` Issues Extra `stat()` Before Every Range Read (`stream-storage/src/lib.rs:185`):** `streams.rs` calls `state.storage.stat(&key)` (`HEAD 1`), then `open_read` calls `self.stat(key)` again (`HEAD 2`), plus `reader_with` (`GET`)! | Every HTTP `206` byte-range segment request performs **2 S3 `HEAD` calls + 1 `GET`** instead of 1 `GET`! Doubles S3 HEAD cost and adds an extra RTT per segment. | Add an internal/trait `open_read_with_known_size(key, size, range)` or pass `meta.size` so `open_read` avoids redundant `stat()` when the caller just called `stat()`. |
| **MEDIUM** | **Unbounded `read_storage_utf8` (`streams.rs:312`):** Buffers entire file into `Vec::new()` without a byte size guard. | A corrupted/oversized manifest or arbitrary `.m3u8` file could spike pod RSS memory. | Cap manifest/VTT reads (e.g., `MAX_MANIFEST_BYTES = 16 MiB`) while reading stream chunks. |

---

### Flow E — Control Plane, Database & Security (`stream-metadata`, `stream-api`, `stream-server`)

| Severity | Current Code & Flaw | Future Scaling Problem | Optimized Solution |
| :--- | :--- | :--- | :--- |
| **CRITICAL** | **No Real Auth / Multi-Tenant Isolation (`stream-server/src/lib.rs:61`, `videos.rs`, `streams.rs`):** `AllowAllAuthPolicy` is hardcoded, and `VideoAsset.tenant_id` is stored on creation but never verified on `list`, `get`, `delete`, or `/streams/*`. | Any caller who knows/guesses a `video_id` can view or delete another tenant's private video, and production deployments lack JWT/API-key enforcement. | Provide config-driven `JwtOrApiKeyAuthPolicy` (`AuthPolicy` port) and pass `TenantScope` into `MetadataStore` queries & stream authorization checks. |
| **HIGH** | **API Process Runs Worker Capability Probes & Coupled Runtime (`stream-server/src/lib.rs:63`):** `ServerMode::All` runs `ffmpeg` CPU/disk load alongside HTTP serving; even `ServerMode::Api` probes `ffmpeg`/`packager`. | Heavy CPU transcodes cause HTTP tail-latency (`p99`) spikes on API/player endpoints; containerizing lean `api`-only pods needlessly requires media binaries or probes. | Only detect media tools & construct `PipelineOrchestrator` when mode includes `Worker`; run `api` and `worker` as separate deployments in production. |
| **MEDIUM** | **`OFFSET` Pagination (`list_videos` in `stream-metadata/src/lib.rs`) & No DB Connection Split:** Uses `LIMIT ? OFFSET ?` and shares 16 SQLite connections across API + Worker. | Deep pagination (`offset=50000`) degrades linearly; multi-pod horizontal scaling is impossible with local SQLite file. | Move to cursor keyset pagination (`(created_at, id) < (?1, ?2)`) and implement a Postgres adapter behind `MetadataStore` + NATS/SQS behind `JobQueue`. |

---

### Flow F — Dashboard & Client (`web/app.js`)

| Severity | Current Code & Flaw | Future Scaling Problem | Optimized Solution |
| :--- | :--- | :--- | :--- |
| **MEDIUM** | **Aggressive Unconditional Polling (`web/app.js`):** Every open tab polls `/healthz` + `/v1/videos` every `2s` continuously, even when tab is hidden (`visibilitychange` ignored), and rebuilds the library/queue DOM every tick (`replaceChildren`). | 500 idle dashboard tabs create 500 req/s of unnecessary DB reads and trigger layout thrashing / image flicker on long lists. | Pause/slow polling when `document.hidden === true`, support `If-None-Match` / `ETag` on `GET /v1/videos` (or SSE events for status transitions), and diff/skip DOM re-renders when payload hash is unchanged. |
| **MEDIUM** | **Single Global Bandwidth Key (`vss_abr_bandwidth_v2`):** Shares one `localStorage` throughput estimate across `127.0.0.1` loopback and remote EC2 endpoints. | Testing on `127.0.0.1` caches `50 Mbps`, then immediately testing throttled EC2 on another tab inherits the loopback seed (until bottleneck guard catches it). | Scope bandwidth key by `state.apiBase` origin (e.g. `vss_abr_bw:${origin}`). |

---

## 4. Low-Level Design (LLD) & SOLID Flaws Summary

| Principle Violated | Location | Specific LLD Flaw | Clean Refactor |
| :--- | :--- | :--- | :--- |
| **SRP / Performance Coupling** | `stream-storage/src/lib.rs` (`open_read`) + `streams.rs` | Handler calls `storage.stat()`, then `storage.open_read()` internally calls `self.stat()` a second time before opening the range reader. | Accept `open_read_bounded(key, range, known_size)` or return `(ObjectMeta, ByteStream)` in one `StorageBackend::open_with_meta` method. |
| **OCP / Runtime Factory Coupling** | `stream-server/src/lib.rs` (`build_runtime_with_logs`) | Hardcodes `AllowAllAuthPolicy`, `SqliteMetadataStore`, `SqliteJobQueue`, and `BoundedManifestCache` directly inside `stream-server`; also builds worker/ffmpeg deps in `ServerMode::Api`. | Split composition into `build_api_runtime` vs `build_worker_runtime`, and select `AuthPolicy` / DB / Queue adapters from `AppConfig`. |
| **Tenant Boundary Leak (ISP/Domain)** | `stream-core/src/ports.rs` (`MetadataStore`) | `TenantScope` is returned by `AuthPolicy::authorize`, yet `MetadataStore::get_video`, `list_videos`, and `transition_video_status` accept no tenant filter. | Pass `Option<&str>` tenant constraint (or `TenantAccess` policy check) into metadata reads and mutations cleanly at port level. |
| **Leaky Infrastructure Assumption** | `stream-storage/src/upload.rs` (`UploadLockRegistry`) | In-process mutex guarantees serial consistency *only* on 1 process, silently breaking under horizontal scaling. | Enforce monotonic `received_bytes` atomically in `MetadataStore::compare_and_advance_offset` + native S3 multipart APIs. |
| **Monolithic Frontend Module** | `web/app.js` (~2,450 lines IIFE) | Single file mixes State Store, API Client, ABR Controller + Bottleneck Watchdog, Storyboard VTT Parser, Uploader, HTTP Probe, and DOM Rendering. | Split cleanly into ES modules (`abr-controller.js`, `storyboard.js`, `uploader.js`, `api-client.js`, `diagnostics.js`, `ui-views.js`) with zero build tooling required (browser native `<script type="module">`). |

---

## 5. Prioritized Fix Roadmap (High ROI, Zero Regression)

### Phase 1 — Quick Wins (1–2 Days, High Impact, Minimal Complexity)
1. **Eliminate Double `HEAD`/`stat()` + DB Hit on Ready VOD Segments:** Cache `(video_id -> Ready)` in-memory in `stream-api` (invalidated on `DELETE`), and merge `stat` + `open_read` in `stream-storage`. *(Cuts segment delivery latency & DB load by ~80%+.)*
2. **Remote Worker Cancellation & Concurrent S3 Uploads:** Check cancellation status inside `HeartbeatGuard`, parallelize `upload_artifacts` (`buffer_unordered(8)`), and skip double `stage_source` copy on LocalFS.
3. **Origin-Scoped ABR Memory & Smart Polling in `web/app.js`:** Pause background polls on `document.hidden`, skip DOM rebuilds when video list hasn't changed, and scope `vss_abr_bandwidth` per `apiBase`.

### Phase 2 — Production Cloud & Multi-Pod Readiness (3–5 Days)
4. **Native S3 Multipart Uploads (`CreateMultipartUpload`/`UploadPart`/`CompleteMultipartUpload`):** Eliminates the O(N²) `LIST`/`STAT` loop and removes the 2x download/re-upload inside `finalize_s3_upload`, plus background stale-upload TTL cleanup.
5. **Config-Driven `AuthPolicy` + Tenant Enforcement + HTTP Timeouts/Rate Limits:** Enforce `TenantScope` cleanly in API/Metadata and add per-chunk upload idle timeouts.
6. **Parallel Per-Track Fallback Packaging & Accurate Per-Rung `CODECS`:** Parallelize FFmpeg fallback muxing cleanly.

### Phase 3 — Scale-Out Evolution (Future High-Traffic Stage)
7. **Postgres `MetadataStore` + NATS/SQS `JobQueue` + CDN Data-Plane Offload** (signed cookies/URLs so video bytes never traverse API pods).
8. **GOP-Split Map-Reduce Distributed Transcoding + Progressive Manifest Publishing.**
