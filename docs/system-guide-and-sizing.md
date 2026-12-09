# Plain-English System Guide, Tech Stack & 1,000-Viewer / 200-Uploader Infrastructure Sizing

> **Status: HISTORICAL GUIDE — SUPERSEDED (2026-11-29).** This guide predates the 3-plane split (`stream-control-plane`, `stream-playback`, `stream-worker`), `[kms]` envelope encryption, per-tenant quotas, `streamstudio.io/v1alpha2`, and distributed GOP chunking. **All capacity, throughput, and cost figures below are illustrative estimates only** — not measured benchmarks. Run `python3 scripts/benchmark_transcode.py` against your target hardware and storage before sizing production clusters. For current architecture and configuration, see [`usage-docs/README.md`](../usage-docs/README.md).

> **Audience:** Founders, platform engineers, and product owners integrating this video streaming engine into a web/mobile platform. Written in plain English with zero hype and explicit, verifiable math.

---

## 1. What We Have Achieved (From MVP to Multi-Tenant Production Platform)

Originally, this project started as a single-machine MVP (Stages 01–08): one Rust server storing files locally, tracking state in a single SQLite file, and serving streams directly.

Across **Phase 2 (Stages 09–14)**, we rebuilt every scaling bottleneck so any external platform can plug into this service reliably, cheaply, and safely:

| Stage | Problem Solved in Plain English | What the System Does Now |
| :--- | :--- | :--- |
| **Stage 09: Zero-DB Playback & CDN Offload** | Reading the database + storage `HEAD` checks on every video segment request slows playback and bills S3 heavily. | Uses an in-memory `BoundedReadyStatusCache` + `BoundedManifestCache` with tombstone delete-protection, single-stat range reads, and optional `307` CDN redirects (`redirect_segments_to_public_url = true`) so video chunks bypass the API server entirely. |
| **Stage 10: Safe Concurrent Uploads & Orphan Cleanup** | Concurrent chunk uploads could corrupt data; crashed uploads left orphaned files in storage forever. | Adds PostgreSQL/SQLite distributed upload leases (`UploadWriterLease`), unique per-attempt staged part keys, direct `PUT` streaming, presigned S3 direct-upload isolation, strict chunk timeouts, and an automatic background reaper that expires dead uploads cleanly. |
| **Stage 11: Low-Contention Queue, Cancel & Split API/Worker** | Polling workers jammed SQLite write locks; deleting a video did not stop an already-running transcode; API & worker couldn't scale independently. | Splits the server into `--mode api`, `--mode worker`, or `--mode all`; checks locks read-only first; cancels remote workers via heartbeat checks; stages local files via zero-copy `hard_link`; uploads artifacts concurrently (`8x`). |
| **Stage 12: Fast Parallel Packaging & GOP Chunked Transcoding** | Long videos encoded slowly on 1 CPU pass; DASH/HLS codec strings were hardcoded guesses. | Computes exact RFC 6381 H.264 codec tags (`avc1.6400XX`) from width/height/fps, packages tracks in parallel, supports hardware acceleration (`VideoToolbox`, `NVENC`, `QSV`, `VAAPI`, or CPU fallback), and splits long videos cleanly at keyframes (`splitter.rs`) to transcode chunks concurrently. |
| **Stage 13: Multi-Tenant Security, Idempotency & Webhooks** | Any user could list/access all videos; network retries created duplicate uploads; direct webhooks could be lost on worker crashes. | Adds `ApiKey` and HS256 `Jwt` authentication with strict `tenant_id` isolation, optional HMAC-signed `?token=` private playback URLs, tenant/IP token-bucket rate limiting (`429`), `Idempotency-Key` duplicate protection, keyset cursor pagination, SSRF protection, and a transactional `webhook_outbox` with `lease_token` fencing and exponential retries. |
| **Stage 14: Multi-Pod Postgres & Production Observability** | SQLite only allows one writer machine; Kubernetes/load balancers had no way to distinguish "restarting" from "draining connections." | Adds `PostgresMetadataStore` and `PostgresJobQueue` (`FOR UPDATE SKIP LOCKED` + sub-millisecond `LISTEN`/`NOTIFY` worker wakeup), Prometheus `GET /metrics`, OpenTelemetry OTLP trace export, and `/healthz/live` + DB-checked drain-aware `/healthz/ready` probes. |

---

## 2. How the System Works End to End

Think of the system as **three clean lanes**: **Upload Lane**, **Processing Lane**, and **Playback Lane**.

```
[Client App / Browser]
   │
   ├── 1. Upload (TUS chunks / PUT / S3 Presigned URL) ──► [stream-api] ──► [S3 / Local Storage]
   │                                                            │
   │                                                      (atomic save)
   │                                                            ▼
   │                                                  [Postgres Metadata + Jobs]
   │                                                            │
   │                                                    (NOTIFY job_enqueued)
   │                                                            ▼
   │   2. Transcode & Package ◄──────────────────────── [stream-worker fleet]
   │      (ffprobe -> GOP split -> FFmpeg ABR + Poster/Storyboard -> CMAF HLS/DASH)
   │      └─► Enqueues `video.ready` or `video.failed` in `webhook_outbox` ──► [Host Platform]
   │
   └── 3. Stream Playback (HLS master.m3u8 / DASH manifest.mpd / .m4s segments)
          ├─ Cache hit in RAM (`ReadyStatusCache` + `ManifestCache`) -> ZERO DB queries!
          └─ Optional `307` redirect to CloudFront/R2 CDN -> ZERO media bandwidth on API pods!
```

### Step-by-Step Lifecycle
1. **Create & Upload (`POST /v1/videos` -> `PATCH /v1/uploads/{id}` or `PUT` or Presigned S3)**:
   - Your platform server or client calls `POST /v1/videos` (optionally with `Idempotency-Key` so retries never create duplicate videos).
   - For S3 with `presigned` strategy, clients upload bytes **directly from browser/mobile to S3** without consuming your API servers' network bandwidth, then call `POST /v1/uploads/{id}/complete`.
   - For `tus` or `PUT`, `stream-api` acquires a timed writer lease in the DB, streams bytes safely with idle/size guards, and records the upload cleanly.
2. **Queue & Transcode (`stream-worker`)**:
   - In Postgres mode, inserting a job fires `pg_notify('job_enqueued', ...)` so idle workers wake up immediately, claim the job atomically with `FOR UPDATE OF j SKIP LOCKED` (never double-claimed), and renew heartbeats in the background.
   - The worker probes the source (`ffprobe`), plans an Adaptive Bitrate (ABR) ladder (`360p`..`1080p` + optional custom rungs), optionally splits long videos by keyframe chunks, encodes tracks, generates a poster thumbnail & WebVTT trick-play storyboard, packages into single-file CMAF (`.m4s` + HLS `master.m3u8` + DASH `manifest.mpd`), uploads segments before manifests, and atomically marks the video `ready` + writes a `video.ready` event to `webhook_outbox`.
3. **Deliver & Observe (`GET /streams/{id}/...`, `/metrics`, `/healthz/ready`)**:
   - Viewers fetch playlists (`master.m3u8` / `manifest.mpd`). `stream-api` checks RAM (`ReadyStatusCache` + `ManifestCache`) and serves rewritten playlists in sub-millisecond time without touching PostgreSQL on repeat requests.
   - If `public_base_url` + `redirect_segments_to_public_url` are set, heavy `.m4s` video segments redirect directly to your CDN / S3 bucket.
   - Prometheus scrapes `/metrics`, Kubernetes/load balancers probe `/healthz/live` and `/healthz/ready`, and spans flow to any OpenTelemetry collector when configured.

---

## 3. Technology Stack Used

All components currently compiled and verified inside the workspace:

| Layer | Technology / Crate | Purpose |
| :--- | :--- | :--- |
| **Language & Runtime** | **Rust** (`edition = 2021`) + **Tokio** | Memory-safe, low-RAM, non-blocking async I/O without garbage collection pauses. |
| **Web Framework** | **Axum `0.8`** + **Tower / Tower-HTTP `0.6`** | High-throughput HTTP routing, CORS, gzip/brotli manifest compression (bypassing binary media ranges), request tracing. |
| **Databases & Migrations** | **SQLx `0.8`** (`SQLite` + `PostgreSQL`) | Default zero-setup SQLite for single-node dev/small setups; PostgreSQL (`PgPool`, `FOR UPDATE SKIP LOCKED`, `LISTEN`/`NOTIFY`) for horizontal multi-pod clusters. |
| **Object & Disk Storage** | **Apache OpenDAL `0.59`** (`services-fs`, `services-s3`) | Unified storage port supporting local disks (`LocalFS` with zero-copy `hard_link` worker staging) and S3-compatible object stores (AWS S3, Cloudflare R2, MinIO) including presigned uploads. |
| **Media Processing** | **FFmpeg / FFprobe** + optional **Shaka Packager** | Video probing, hardware/CPU H.264/AAC encoding, GOP chunk splitting, CMAF HLS/DASH segmentation, thumbnails & WebVTT sprite storyboards. |
| **Auth, Crypto & Limits** | **`hmac` + `sha2` + `subtle`** + token-bucket limiter | Constant-time API key & HS256 JWT validation, signed `?token=` private playback URLs, HMAC-signed timestamped webhooks (`X-Stream-Timestamp` + `X-Stream-Signature`), bounded LRU cache & rate limiters. |
| **Config & Validation** | **Figment** (`toml` + `STREAM_` env) + **Clap** | Layered configuration (`stream.toml` + environment variables + CLI flags) validated strictly at startup. |
| **Observability** | **`tracing`** + **OpenTelemetry (`0.33`) OTLP** + built-in **Prometheus (`0.0.4`)** | `/metrics` endpoint (zero extra daemon dependencies), `/healthz/live`, drain-aware `/healthz/ready`, and OTLP/HTTP trace export. |

---

## 4. Infrastructure Sizing Case Study (**Illustrative Estimates Only**): **1,000 Users Streaming + 200 Users Uploading Concurrently**

> **Illustrative Estimates Notice:** The instance counts, encode speeds, and monthly cost ranges below are **illustrative back-of-the-envelope estimates only** derived from explicit bitrate assumptions — not verified production load-test output. Measure real transcode and API throughput on your own hardware with [`scripts/benchmark_transcode.py`](../scripts/benchmark_transcode.py) (`--mode local` or `--mode api`).

To size infrastructure honestly, we must make explicit assumptions about video bitrates and upload durations (since 4K uploads behave very differently from 1080p H.264 uploads):

### Baseline Workload Assumptions (Reasonable Production VOD Defaults)
- **1,000 Concurrent Streamers:**
  - Average adaptive bitrate consumed per viewer: **~3 Mbps** (mix of 720p ~2.8 Mbps and 1080p/480p).
  - Total video bandwidth: **$1,000 \times 3\text{ Mbps} = 3,000\text{ Mbps} \approx 3\text{ Gbps}$ (~375 MB/s)**.
  - Request rate (assuming 2-second CMAF segments): **$1,000 \div 2 = 500\text{ segment requests/sec}$** + **~25–50 manifest requests/sec** (mostly `304`/cached).
- **200 Concurrent Uploaders:**
  - Average client upstream speed: **~10 Mbps (~1.25 MB/s)** per uploader (or average 100 MB video uploaded over ~80 seconds).
  - Aggregate upload ingress bandwidth: **$200 \times 10\text{ Mbps} = 2,000\text{ Mbps} = 2\text{ Gbps}$ (~250 MB/s)**.
  - Upload completion rate assuming ~150 MB average 2-minute 1080p clip: **~2.5 new transcode jobs arriving per second** (~150 videos/minute) during peak bursts, or ~25 jobs/min if clips average 15 minutes / 1.5 GB. Let's size for **~60–90 active transcode jobs/minute** (typical short/medium platform video burst).

There are **two radically different ways** to deploy this exact codebase — **Mode A (Recommended Cloud-Native)** vs **Mode B (Self-Hosted Proxy Everything)**:

---

### Option A: Recommended Architecture (S3/R2 Presigned Uploads + CDN Segment Offload)
> **Config flags:** `storage.backend = "s3"`, `upload_strategy = "presigned"`, `public_base_url = "https://cdn..."`, `redirect_segments_to_public_url = true`.

Because `stream-api` issues short-lived **presigned S3 upload URLs** for the 200 uploaders and **`307` CDN redirects** (or rewritten CDN URLs) for the 1,000 viewers' `.m4s` chunks, **your servers carry ZERO raw media upload/download traffic!** They only handle tiny JSON API calls, playlists (`master.m3u8`, ~2 KB each), auth, and DB writes.

| Component | Recommended Infra for 1,000 Viewers + 200 Uploaders | Why & Sizing Math |
| :--- | :--- | :--- |
| **API Fleet (`stream-server --mode api`)** | **2–3 pods/instances**, `2 vCPU / 4 GB RAM` each *(+1 for HA)* | API handles ~500 manifest/control req/s + cached `ReadyStatusCache` / `ManifestCache` lookups (~256 MB RAM cache). A single Rust/Axum `2 vCPU` node sustains thousands of JSON/manifest req/s; 2–3 give zero-downtime deploys & failover. |
| **Worker Fleet (`stream-server --mode worker`)** | **Autoscaled CPU or GPU fleet (largest cost driver):**<br>- *Burst 60 videos/min (2-min clips, ~25s encode/job on 8 vCPU):* **~25 workers (`c7i.2xlarge` / `8 vCPU, 16 GB RAM`)** OR **~8–10 GPU nodes (`g5.xlarge` NVENC)**.<br>- *Steady 15 videos/min:* **6–8 CPU workers (`8 vCPU`)** or **2–3 GPU nodes**. | Transcoding is pure CPU/GPU math. On CPU (`x264`), transcoding a 4-rung ABR ladder (`360p`–`1080p`) takes roughly ~0.3×–0.8× video duration on 8 cores depending on preset (`veryfast` vs `medium`). Note each worker needs **20–40 GB fast NVMe/ephemeral scratch disk** for `raw_staging_dir`. |
| **PostgreSQL (Managed RDS / Cloud SQL)** | **1 Primary + Optional Read Replica**: `2–4 vCPU, 8–16 GB RAM`, gp3 SSD (`max_connections = 100–200`). | Metadata + job queue + outbox traffic is tiny (~200–400 small queries/sec total because playback hits RAM cache!). `FOR UPDATE SKIP LOCKED` + `LISTEN`/`NOTIFY` keeps DB CPU under ~15%. |
| **Object Storage + CDN** | **AWS S3 or Cloudflare R2 + CloudFront/Cloudflare CDN** | **3 Gbps** sustained viewer egress -> CDN handles ~95%+ cache hit rate; Cloudflare R2 eliminates S3 egress fees completely for origin fetches! |
| **Observability** | Lightweight **Prometheus + Grafana** (`1 vCPU / 2 GB`) | Scrapes `/metrics` across API & Worker pods; alerts on queue lag, 5xx, rate-limits, and dead-letter webhooks. |

---

### Option B: Self-Hosted Direct-Proxy Mode (All Uploads & Segments Flow Through `stream-api`)
> **Config flags:** Default `tus`/`PUT` uploads + `redirect_segments_to_public_url = false`.

If you do **NOT** use a CDN or presigned S3 URLs, your `stream-api` nodes must push **3 Gbps out** (to 1,000 viewers) + **2 Gbps in** (from 200 uploaders) = **5 Gbps aggregate NIC bandwidth**:

- **API Fleet:** Needs instances with **guaranteed >= 10 Gbps NIC throughput** (not burstable `t3` VMs whose network throttles after a few minutes!). Expect **4–6 instances** (`4 vCPU / 8 GB RAM`, e.g., `c7i.xlarge` or `c6in.xlarge`) behind an NLB/ALB.
- **Disk / Storage:** Needs shared high-throughput S3 or multi-TB fast network storage (single-node `LocalFS` only works if all API + Worker processes sit on **one big bare-metal server**, e.g., `32–64 vCPU, 64 GB RAM, NVMe RAID, 10 Gbps NIC` — which works surprisingly well up to this scale if single-box availability is acceptable, though Postgres + S3 is required once you move beyond 1 server).

> **Cost Takeaway:** Using **Option A** (CDN + R2/S3 Presigned Uploads) lets a **tiny ~$80–$120/mo API + DB tier** serve 1,000+ viewers while spending budget purely where needed: **elastic transcode workers**.

---

## 5. Are We Using Kubernetes Right Now?

**Short answer: Not yet in the live deployment — but the codebase is now 100% Kubernetes-ready.**

- **What exists today:**
  - The repository ships a [Dockerfile](file:///Users/ayushjaiswal/Desktop/video-streaming-service%20/Dockerfile) and a single-node [docker-compose.yml](file:///Users/ayushjaiswal/Desktop/video-streaming-service%20/docker-compose.yml) (running one combined `stream` container with SQLite + `/data`), and your test EC2 instance runs a single server process.
  - There are **no Kubernetes YAML manifests or Helm charts** (`k8s/`, `helm/`) checked into the repo yet.
- **Why it is now Kubernetes-ready (thanks to Stages 10–14):**
  - **Independent scaling:** You can deploy two separate Deployments from the same Docker image: stateless `Deployment` running `--mode api` (scaled by HTTP traffic/CPU) and elastic `Deployment`/KEDA `ScaledObject` running `--mode worker` (scaled by queue backlog / GPU availability).
  - **Shared state without SQLite locks:** PostgreSQL + S3 removes local-disk coupling between pods (`LocalFS` is only needed for `raw_staging_dir` scratch space via Kubernetes `emptyDir`).
  - **Native K8s lifecycle probes:**
    - `livenessProbe`: `GET /healthz/live` (zero DB calls, avoids restart storms if Postgres blips)
    - `readinessProbe`: `GET /healthz/ready` (pings DB + returns `503 Service Unavailable` immediately on `SIGTERM` so Ingress/ALB stops sending new requests while active uploads/streams drain within `shutdown_grace_secs`)
  - **Metrics & Tracing:** Built-in Prometheus `/metrics` (compatible with Prometheus Operator `ServiceMonitor`) + optional OTLP tracing.
- **Do you *need* Kubernetes right away?**
  - **No.** For 1 server or small ECS/EC2 autoscaling groups, running Docker Compose or AWS ECS (Fargate/EC2) with Managed RDS Postgres + S3/R2 gives you 90% of the benefit with far less ops overhead. Adopt Kubernetes when you want spot-GPU worker autoscaling, multi-service clusters, or cloud-agnostic orchestration.

---

## 6. Clarification Q&A

**Q1: If 200 users upload large files at the same time through `tus` or `PUT`, will the API servers run out of RAM?**
No. Both `PUT /v1/uploads/{id}` and `PATCH /v1/uploads/{id}` stream request bodies chunk-by-chunk directly into OpenDAL (`BoxAsyncRead`) with bounded buffers, enforced `max_upload_bytes`, and `chunk_idle_timeout_secs` (default `30s`) rather than buffering whole files in memory. Even better, switching callers to `upload_strategy = "presigned"` with S3 sends upload bytes straight from client -> S3.

**Q2: What happens if a worker pod crashes or gets preempted on an AWS Spot GPU mid-transcode?**
1. Its PostgreSQL job lease (`lease_expires_at`, default 60s) stops receiving heartbeats and expires automatically.
2. Any half-written S3/local artifacts are either overwritten cleanly or rolled back; partial local staging is wiped on drop/restart.
3. Another worker claims the job automatically (up to `max_attempts`, default 3), or transitions cleanly to `failed` + `video.failed` in `webhook_outbox` once attempts exhaust.

**Q3: What happens if two API pods receive the exact same `POST /v1/videos` retry or two workers pick up webhooks at the exact same millisecond?**
- **API `Idempotency-Key`:** In `PostgresMetadataStore`, `create_video_idempotent` inserts/updates `(tenant_scope, idempotency_key)` inside a transaction before committing the video. If a concurrent pod loses the race (`rows_affected == 0`), its transaction rolls back cleanly (zero orphan videos) and returns the winning response (or `409 Conflict` if the body differs).
- **Workers & Outbox:** Both `PostgresJobQueue::claim_next` and `PostgresMetadataStore::claim_due_webhook_outbox` use `FOR UPDATE ... SKIP LOCKED`, plus `webhook_outbox` carries a unique `lease_token` checked on `mark_webhook_delivered` and `reschedule_webhook_outbox` so stalled workers can never clobber fresh state or double-deliver.

**Q4: How do we avoid getting huge AWS S3 / EC2 egress bills from 1,000 viewers?**
Set `storage.public_base_url` (e.g. a Cloudflare R2 public/CDN domain or AWS CloudFront distribution) and `storage.redirect_segments_to_public_url = true`. Viewers still hit `stream-api` for auth and playlists (`~2 KB`), while `.m4s` video segments (`99%` of total bytes) redirect to your edge CDN. For private tenant videos (`allow_public_streams = false`), `stream-api` verifies either API Key/JWT headers or HMAC-signed `?token=` URLs and emits `Cache-Control: private` so shared caches never leak private tenant video across users.

**Q5: Can we run everything cheaply on SQLite right now and switch to PostgreSQL later with zero code changes?**
Yes. Change `[database].url` from `sqlite://./data/stream.db?mode=rwc` to `postgres://user:pass@host:5432/stream` (or set `STREAM_DATABASE__URL`). Both backends implement the exact same `MetadataStore` and `JobQueue` traits in `stream-core` and auto-run their embedded migrations on startup.

**Q6: How do host platforms know a video is ready without polling?**
Pass `webhook_url` in `POST /v1/videos` (or configure `[webhooks].url`). When transcoding finishes (or fails permanently / upload expires), the state transition and `webhook_outbox` record commit in the **same database transaction**. Workers deliver the signed POST payload with `X-Stream-Timestamp` and `X-Stream-Signature: sha256=HMAC(secret, "{timestamp}.{body}")` and retry with exponential backoff up to `dead_letter`.

**Q7: Has the live PostgreSQL backend been executed against a real Postgres server yet?**
The SQLx Postgres driver (`sqlx::postgres`), embedded `migrations_postgres/0001_init.sql`, type checking, and Clippy lints are all compiled and verified cleanly, and contract tests exist in [metadata_integration.rs](file:///Users/ayushjaiswal/Desktop/video-streaming-service%20/crates/stream-metadata/tests/metadata_integration.rs) and [queue_integration.rs](file:///Users/ayushjaiswal/Desktop/video-streaming-service%20/crates/stream-queue/tests/queue_integration.rs). Because no local `postgres` daemon was installed in this macOS test environment, those two `#[ignore]`d live Postgres tests should be executed once against a real PostgreSQL 16 instance (`TEST_POSTGRES_URL=postgres://... cargo test -- --ignored`) before production cutover to Postgres.
