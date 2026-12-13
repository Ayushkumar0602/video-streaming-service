# 09 — Software Engineer's System Design Guide: Scaling the Video Streaming Platform

If you are integrating or operating this service in production, treat it as **three independently scaling planes** backed by a strong consistency metadata ledger (PostgreSQL), object storage (S3/R2/GCS/AzBlob), and edge delivery (CloudFront/Cloudflare/presigned URLs).

This guide walks through **how a software engineer designs, sizes, secures, and scales the platform** across **10 core architectural components**, explaining trade-offs, bottlenecks, and exact configuration knobs for each component.

---

## High-Level Scalable Architecture

```mermaid
flowchart LR
  Client["Web / Mobile Clients"]
  WAF["Edge WAF & Rate Limiter"]
  LB["Ingress Router (ALB / Nginx / Envoy)"]
  CP["Control Plane Fleet (stream-control-plane)"]
  PB["Playback Fleet (stream-playback)"]
  PG[("PostgreSQL Primary + Read Replicas")]
  Redis[("Optional Redis Streams Wakeups")]
  Workers["Worker Fleet (stream-worker / GPU / Custom)"]
  Obj["Object Storage (S3 / R2 / GCS / AzBlob)"]
  CDN["CDN Edge (CloudFront / Cloudflare)"]

  Client --> WAF --> LB
  LB -->|"/v1/videos*, /v1/uploads*"| CP
  LB -->|"/streams/*, /watch/*, /v1/videos/*/abr-config"| PB
  CP --> PG
  PB --> PG
  CP -.->|LISTEN/NOTIFY + optional Streams| Redis
  Workers -->|HTTPS /v1/internal/workers/*| CP
  Client -->|Direct Presigned PUT| Obj
  Workers -->|Direct Presigned GET/PUT| Obj
  CDN -->|Signed Origin Fetch| Obj
  Client -->|Manifest from PB, Segments via CDN or S3| CDN
```

---

## Component 1: Edge Ingress & Path-Based Plane Isolation

**Goal:** Ensure high-volume viewer playlist traffic never contends with upload/control mutations, while protecting `/admin/*` from the public internet.

- **Traffic Split Rule:**
  1. `/streams/*` (including `/streams/*/encryption.key`), `/watch/*`, `/v1/videos/*/abr-config`, `/v1/videos/*/playback-session` -> `stream-playback` (must share `STREAM_MASTER_KEY` / `[kms]` with Control Plane for AES-128 key derivation)
  2. `/v1/videos*`, `/v1/uploads*`, `/v1/storage*`, `/v1/internal/workers/*`, `/` -> `stream-control-plane`
- **Admin Isolation:** Enable `security.admin_listen_addr = "127.0.0.1:9090"` (or private internal ALB CIDR) with `security.public_expose_admin = false`. Public ingress returns `404` for `/admin/*`, `/v1/admin/*`, `/v1/storage/*`, `/v1/audit/events`, and `/v1/diagnostics/logs`.
- **Rate Limiting:** Set `[server].rate_limit_rps` on Control Plane APIs (`50–200` RPS/IP) and higher `[server].streams_rate_limit_rps` (`300–2000` RPS/IP) on `stream-playback`.

---

## Component 2: Direct-to-Object-Store Ingest Plane (Zero-Proxy Uploads)

**Goal:** Keep raw video gigabytes off Control Plane memory/NICs so 1,000 concurrent uploaders never saturate API servers.

- **Recommended Strategy Selection in Application Backend / SPA:**
  - `<= 5 GiB` under IAM Task Roles (`aws` / `irsa` / `imdsv2` without static env keys): use `upload_strategy = "presigned"` (single presigned `PUT` directly to S3/R2/GCS).
  - Multi-GB resumable uploads when static storage keys or BYOS S3/R2 profiles are present: use `upload_strategy = "multipart_presigned"` (`8 MiB`–`32 MiB` parts via `POST /v1/uploads/{id}/parts` -> `POST /v1/uploads/{id}/complete`).
  - Browser / mobile networks without direct bucket CORS or `local` storage fallback: automatically fall back to `tus` chunked `PATCH /v1/uploads/{upload_id}`.
- **Storage Hygiene:** Always set `delete_raw_after_ready = true` on production profiles and configure S3/R2 lifecycle rules to abort incomplete multipart uploads after `1–2 days`. Send periodic `POST /v1/uploads/{upload_id}/progress` heartbeats so stalled uploads stay visible in Ops dashboards.

---

## Component 3: Metadata Ledger, Connection Pooling & Cache Coherency

**Goal:** Guarantee durable job state transitions without turning PostgreSQL into a playback bottleneck.

- **Database Topology:** PostgreSQL 16+ Primary for writes (`stream-control-plane`, migrations `PG_MIGRATOR`) and low-latency reads. Notice `stream-playback` runs **zero migrations** and serves cached readiness/manifests (`ReadyStatusCache`, `BoundedManifestCache`, singleflight coalescing) so viral viewer bursts hit RAM, not SQL!
- **Cross-Instance Invalidations:** `PostgresNotifyControlBus` listens on `stream_control_events` (`LISTEN/NOTIFY`) to immediately evict caches and sync `RuntimePolicy`, `StorageProfile`, `AuthPolicy`, `ApiKeyRevoked`, and `VideoCancelled` across every Control Plane and Playback pod within milliseconds.
- **Cross-Region Playback Tuning:** When placing `stream-playback` in a remote region (`ap-south-1` connected to `us-east-1` RDS over VPC peering), increase `[database].acquire_timeout_secs` (`10–15s`) so cross-region TLS handshakes never time out on startup.

---

## Component 4: Identity, RBAC & Multi-Tenant Isolation Layer

**Goal:** Prevent cross-tenant leaks (`404` enumeration defense on playback, `403` on control mutations) without tight IdP coupling.

- **IdP Claim Design:**
  - With `auth.mode = "oidc"` (Cognito, Auth0, Okta, Keycloak), pass tenant ID via a signed claim (`oidc_tenant_claim = "custom:tenant_id"` or `"org_id"`). **Important:** Emit roles in `"roles": ["uploader"]` (or `"role"`) if using IdP admin delegation, or restrict public IdP tokens to tenant scope and keep operator actions behind `admin_bootstrap_token` / internal `api_key`s.
  - Pair `auth.mode = "oidc"` or `"jwt"` with `security.hardened = true` so startup rejects wildcard `"*"` CORS or unauthenticated routes.
- **Admission Quotas:** Always define a wildcard `"*"` default `TenantQuota` row (`PUT /v1/admin/quotas/*`) plus tier overrides (`tenant_id`) to cap `max_storage_bytes`, `max_concurrent_uploads`, `max_active_jobs`, `max_video_duration_secs`, and `max_source_pixels`.

---

## Component 5: KMS, Envelope Encryption & Secret Management

**Goal:** Keep storage credentials (`storage_profiles`), webhook secrets, and AES-128 media keys encrypted at rest with uniform key derivation across Control Plane and Playback.

- **Master Key Setup:** Generate a strict 32-byte key (`openssl rand -hex 32` or 44-char base64 from `openssl rand -base64 32`) for `STREAM_MASTER_KEY`, or configure external KMS (`[kms].provider = "aws_kms_http"` or `"vault_transit"`).
- **Consistency Rule:** `stream-control-plane` and every `stream-playback` replica **must share identical** `[kms]` config, `STREAM_MASTER_KEY`, and `STREAM_AUTH__PLAYBACK_SIGNING_SECRET`, while `stream-worker` needs **none** of them in HTTPS mode (`STREAM_CONTROL_PLANE_URL`).
- **Worker Secret Isolation:** Enforce separate `>= 32`-byte secrets for `STREAM_WORKER_CONTROL_TOKEN`, `[webhooks].secret`, and `[auth].jwt_hs256_secret`.

---

## Component 6: Transcode Queue & Leader Maintenance Coordinator

**Goal:** Zero duplicate encodes, automatic zombie recovery, and push wakeup latency under burst load.

- **Leased SQL CAS + Maintenance Sweeps:** Every claimed job holds an atomic lease (`claimed_by`, `attempt`, `lease_expires_at`). Leader-elected `MaintenanceCoordinator` sweeps every `15s` to reclaim expired leases back to `queued`, purge `deletion_jobs`, and flush `webhook_outbox` retries.
- **High-Scale Wakeups:** Keep SQL leases as source of truth (`backend = "sql"`) for up to ~50 workers; beyond that, enable `[queue].backend = "redis_streams"` (`rediss://` TLS) or `"http_bridge"` for sub-second push dispatch across hundreds of worker containers.
- **Autoscaling Signal:** Poll `GET /v1/admin/overview` or Prometheus metrics (`stream_jobs_queued`, `oldest_queued_age_secs`) to drive KEDA / ECS Target Tracking / Karpenter node provisioning.

---

## Component 7: Heterogeneous Transcode Worker Pool & GPU Acceleration

**Goal:** Maximize encode throughput per dollar while remaining resilient to spot preemptions.

- **Isolation Model:** Run `stream-worker` exclusively in **DB-less HTTPS mode** (`STREAM_CONTROL_PLANE_URL` + `STREAM_WORKER_CONTROL_TOKEN`). Workers receive short-lived presigned source URLs and presigned output target URLs (`presign-uploads` / `presign-downloads`) so compromised codecs or malicious media files never touch DB credentials or broad IAM bucket policies.
- **Capacity Math:** Each worker honors `STREAM_TRANSCODER__MAX_CONCURRENT_JOBS` (default `2`). Run 1 job per `2–4 vCPU` on CPU workers (or `2–6` concurrent jobs per NVIDIA T4/L4 GPU via NVENC `scale_cuda`), and always validate staging disk headroom via `min_free_staging_bytes`.
- **Orientation-Aware ABR Ladder:** Ensure custom pipelines consider display orientation (`1920x806` widescreen, `1080x1920` portrait) so valid `1080p` sources aren't capped to `720p`.

---

## Component 8: Distributed GOP Chunk DAG (`split -> chunk -> stitch`)

**Goal:** Turn 60-minute 4K encodes from single-node bottlenecks into sub-minute parallel fanouts.

- Enable `distributed_chunking = true` with `distributed_split_min_secs = 300` (5 min):
  1. Worker 1 claims `split`, probes audio/keyframes, splits GOP boundaries, generates poster/sprite thumbnails, uploads `tmp_chunks/chunk_XXXX.mkv` + `audio.m4a`, and calls `POST /fanout`.
  2. `N` CPU/GPU workers claim `chunk` jobs concurrently, encode ABR tracks (`tmp_chunks/out_XXXX/...`), and call `POST /chunk-complete`.
  3. Last completing chunk atomically enqueues `stitch`, which concatenates fMP4 tracks directly (`frag_keyframe+empty_moov+default_base_moof`) and calls `POST /complete`.
- **Operational Caveat:** Keep `max_attempts >= 3` and monitor `/v1/admin/jobs?status=failed`; if a `stitch` job permanently dead-letters and cleans up `tmp_chunks/`, re-ingest from `raw/source` or keep `delete_raw_after_ready = true` paired with clean retries.

---

## Component 9: Zero-Hop Edge Delivery, CDN Caching & Private Security

**Goal:** Handle 100k+ concurrent viewers with zero segment bytes proxied through your compute tier.

- **Zero-Hop Production Default:** Set `abr_player.direct_segment_uris = true`. `stream-playback` injects short-lived signed segment URLs into child playlists (`v_*/playlist.m3u8`), so browsers stream CMAF chunks (`BYTERANGE` or `.m4s`) directly from CloudFront or Cloudflare CDN!
- **Signing Selection:**
  - **Best Cache Hit Ratio:** `edge_signing_mode = "cloudfront_prefix"` with `cloudfront_prefix_bucket_secs = 60` and `signed_url_ttl_secs = 300` (all viewers in the same 60s window share identical CDN query signatures, achieving >95% edge cache hit rates!).
  - **No CDN / Bucket Direct:** `edge_signing_mode = "presigned_get"` (`15..=300s` TTL) directly to S3/R2.
- **AES-128 Key Gate:** `#EXT-X-KEY` always points to `/streams/{id}/encryption.key` with `Cache-Control: private, no-store`, enforcing live subscription/revocation checks per session without re-encrypting stored segments.

---

## Component 10: Observability, Benchmarking & SLO Governance

**Goal:** Measure capacity empirically before committing production budgets and detect regressions early.

- **Empirical Sizing:** Always benchmark representative assets (`scripts/benchmark_transcode.py --mode local` and `--mode api`) to record real encode speed factor (`fps / real-time`), staging disk peak, and `direct_segment_uris` latency breakdown.
- **Key Production SLOs & Alerts:**
  - Control API p99 `< 150ms`, error rate `< 0.5%`
  - Playback `master.m3u8` p99 `< 80ms` (`stream_cache_lookups_total` hit ratio `> 85%`)
  - Queue wait `oldest_queued_age_secs < 60s` (`> 120s` triggers worker scale-out)
  - Webhook dead-letter count `== 0`, Deletion dead-letter count `== 0`, Worker stale heartbeat count `== 0`
- **Secret-Safe Telemetry:** Redact `?token=` and presigned URL query strings (`TraceLayer` automatically redacts `?token=REDACTED` in spans).
