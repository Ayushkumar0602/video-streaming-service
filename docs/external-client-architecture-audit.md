# Architectural Audit & Pluggable "Core Box + Attachments" Blueprint

> **Status: HISTORICAL AUDIT — SUPERSEDED (2026-11-29).** Most items flagged here (`NoopEdgeUrlSigner` default, plaintext `r2-runtime.json`, missing AzBlob/GCS/BYOS, missing audit events, single-node state) have since been implemented and refactored into the 3-plane architecture. See [`usage-docs/README.md`](../usage-docs/README.md) and [`docs/superpowers/specs/2026-12-06-three-plane-production-architecture-design.md`](./superpowers/specs/2026-12-06-three-plane-production-architecture-design.md) for current contracts.

**Audience:** Platform engineering, infrastructure architects, and external developer integrators  
**Scope:** Complete code-backed audit of hidden flaws, cloud egress/cost traps, multi-node deployment blockers, security gaps, and the target **"Core Box + External Attachments"** architecture supporting AWS, Cloudflare, Azure, GCP, and custom self-hosted stacks via **Manifest Files or Admin UI**.

---

## Executive Summary

Today, the inner core of the service (`stream-core`, `stream-media`, `stream-api`, `stream-worker`) cleanly separates domain types and ports (`StorageBackend`, `MetadataStore`, `JobQueue`, `TranscodeEngine`, `Packager`, `EdgeUrlSigner`, `AuthPolicy`, `StorageResolver`). However, inspecting the runtime wiring and storage/media code reveals **five structural flaws** that will either bankrupt bandwidth/compute costs at scale or break as soon as an external developer deploys across multiple nodes (ECS/EKS) or across cloud providers (AWS + Cloudflare + Azure):

1. **Multi-Hop Proxy & Cross-Cloud Data Loops (Cost Trap):** Client uploads pass through the API server, staged chunks get re-downloaded and re-uploaded (`assemble_s3_parts`), workers pull source media across the WAN to `./data/tmp` in tiny **64 KiB** sequential HTTP Range chunks (`open_read_known_size`), push outputs back, and **`NoopEdgeUrlSigner`** proxies every viewer playback segment back through the API server.
2. **Single-Node State Split-Brain:** Runtime storage config (`./data/r2-runtime.json`), in-memory caches (`ManifestCache`, `ReadyStatusCache`), rate limiters (`TokenBucketRateLimiter`), and `CancellationRegistry` live on local container disk/RAM. Adding a second API or worker pod in ECS/EKS immediately causes inconsistency and failures.
3. **Hardcoded Provider Surface:** Storage only knows `Local` and `S3` (no Azure Blob / GCS adapters wired despite OpenDAL support); compute is hardcoded to local `ffmpeg`/`shaka-packager` subprocesses with no ECS/EKS/GPU/Serverless executor attachment; CDN signing is hardcoded to `NoopEdgeUrlSigner`.
4. **Control-Plane Security & Secret Storage Gaps:** External storage credentials (`r2-runtime.json`) sit unencrypted on local disk, `AuthMode::Disabled` defaults open with `CORS: *` on admin endpoints, there is no per-tenant BYOS (Bring Your Own Storage), `encryption: None` is hardcoded in CMAF packaging, and SSRF validation lacks DNS-pinning against rebinding.
5. **No Declarative Deployment/Attachment Manifest or Control-Plane Engine:** Configuration is loaded once at startup from static TOML/env (`AppConfig`), rather than hot-loading **Core Box + External Attachment Manifests** (`Storage`, `Compute`, `Queue`, `DB`, `CDN`, `Secrets`, `Auth`) cleanly across nodes.

---

## Part 1 — All Unseen Flaws Found in the Codebase

### Critical Flaws (Must Fix Before Production External Use)

#### 1. The 5-Hop Bandwidth & Compute Cost Trap ("Cloudflare R2 Ping-Pong" + Proxied Playback)
Look at what actually happens today in bytes moved across network interfaces when `R2` (or `S3`) is attached to an external compute server (e.g., AWS EC2/ECS/EKS):

```text
TODAY (5 Network Hops through your Compute Server):
  [1] Viewer/Creator Browser ──(58 MB upload)──▶ EC2 API (/v1/uploads)
  [2] EC2 API                ──(58 MB write)───▶ Cloudflare R2 (raw/source.mp4)
       *(and if tus is used: EC2 API downloads staged parts from R2 and re-uploads!)*
  [3] Cloudflare R2          ──(58 MB pulled at 64 KiB/req!)──▶ EC2 Worker (./data/tmp)
  [4] EC2 Worker             ──(~120 MB ABR outputs)─────────▶ Cloudflare R2 (cmaf/*)
  [5] Cloudflare R2          ──(N × 120 MB per viewer!)──────▶ EC2 API ──▶ Viewers
```

* **Why this bankrupts the deployment:**
  * **Ingress & Egress Multiplier:** For a single 100 MB video watched by 1,000 viewers (~120 GB served), your compute server pays NIC + cloud egress twice if running on AWS/Azure (`~120 GB AWS EC2 outbound = ~$10.80 per single popular video`, even though Cloudflare R2 itself has `$0` egress!).
  * **3-Hop `tus` Finalization on S3/R2 (`crates/stream-storage/src/upload.rs:773-818`):** `assemble_s3_parts` downloads every staged part object (`op.reader_with(part_key)`) back into the API server's memory and streams them back up via `writer.write(chunk)` instead of using native S3/R2 server-side **`UploadPartCopy`** (`write_can_copy_from`).
  * **934 HTTP Round-Trips per 58 MB Worker Read (`crates/stream-storage/src/lib.rs:315-319`):** `open_read_known_size` sets `.chunk(IO_CHUNK_SIZE)` (`64 KiB`) unconditionally, even on remote S3/R2 reads. Downloading a 58.3 MB file from R2 inside `stage_source` triggers **~934 separate HTTPS `GET Range` requests**, taking ~4m40s at ~0.5 MB/s before FFmpeg even starts!
  * **`NoopEdgeUrlSigner` Hardcoded (`crates/stream-server/src/lib.rs:212`):** `AppState.url_signer` is always wired to `NoopEdgeUrlSigner`, and `StorageConfig.redirect_segments_to_public_url` defaults to `false`. Unless an external developer writes Rust code to swap `EdgeUrlSigner`, **100% of playback traffic proxies through the Rust API server**.
  * **Double Storage Billing by Default (`crates/stream-core/src/config.rs:283`):** `delete_raw_after_ready` defaults to `false`, keeping every raw uploaded source file alongside all encoded renditions permanently.

#### 2. Split-Brain Local State Breaks Multi-Node Compute (`ECS` / `EKS` / Auto-Scaled `EC2`)
* **Local JSON Runtime State (`crates/stream-storage/src/runtime.rs`):** `RuntimeStorageResolver` persists R2 credentials and `active_upload_target` to `./data/r2-runtime.json` on the local container filesystem and holds state in an in-memory `RwLock`.
  * **Failure mode:** In EKS/ECS with 3 API replicas and 4 Worker pods, submitting `PUT /v1/storage/r2` hits API Pod #1. API Pods #2–#3 and all 4 Workers **never learn R2 was connected** and reject uploads/jobs with `"storage location 'r2' is not configured on this server"`.
* **Local Memory-Only Caches & Cancellations (`crates/stream-api/src/state.rs`):**
  * `CancellationRegistry` only cancels workers in the *same* OS process (`Api` pod cannot immediately interrupt a `Worker` pod except via the ~20s DB lease heartbeat loop).
  * `BoundedManifestCache`, `BoundedReadyStatusCache`, and `TokenBucketRateLimiter` are per-pod memory maps (`DELETE /v1/videos/{id}` does not invalidate peer API pods' caches immediately, and `rate_limit_rps` multiplies silently by replica count).
* **No Worker Disk/Resource Admission Control (`crates/stream-worker/src/orchestrator.rs`):** Workers claim jobs via `claim_next` without checking free space in `./data/tmp` (`transcoder.raw_staging_dir`) or active CPU/GPU load, risking `ENOSPC` crashes on ECS Fargate (20 GiB ephemeral disk default) during concurrent large uploads.

#### 3. Security, Secrets, & Isolation Gaps
* **Plaintext Cloud Credentials at Rest:** `data/r2-runtime.json` stores `secret_access_key` unencrypted in JSON (`0600`). There is no envelope encryption (AEAD with KMS / master KEK) or external secret provider (`AWS Secrets Manager`, `Azure Key Vault`, `HashiCorp Vault`).
* **Insecure Out-of-the-Box Admin Defaults (`crates/stream-core/src/config.rs:240, 469`):** `AuthMode::Disabled` + `cors_allowed_origins: ["*"]` means any freshly booted node exposes `/v1/storage/r2`, `/v1/videos`, and `/v1/diagnostics/logs` unauthenticated on `:8080` unless locked down manually in TOML/env.
* **Single Global R2 Attachment (No Per-Tenant BYOS):** `/v1/storage/r2` mutates one global R2 slot for the entire cluster rather than scoped `tenant_id -> StorageProfile` attachments with tenant-level isolation, quotas, and independent rotation.
* **DNS Rebinding TOCTOU in SSRF Guard (`crates/stream-core/src/config.rs:1266`):** `validate_webhook_target_url` resolves DNS/host syntax *before* OpenDAL/reqwest opens a TCP socket; a malicious endpoint resolving publicly during check and privately (`169.254.169.254` / `10.0.0.0/8`) milliseconds later could bypass URL validation.
* **Hardcoded Unencrypted Media Output (`crates/stream-worker/src/orchestrator.rs:641, 673`):** `encryption: None` is passed to `TranscodeRequest` and `PackageRequest`; external clients needing HLS AES-128 / CENC DRM cannot attach a key server (`KMS`/`CPIX`).
* **Missing Control-Plane Audit Trail:** Admin actions (connecting/disconnecting storage, switching default targets, deleting tenant assets) emit transient tracing logs only—no durable `audit_events` table.

---

### High-Severity Architecture & Extensibility Gaps

#### 4. Compute & Orchestration Is Locked to One Binary Model
* `ServerMode` (`all | api | worker`) in [config.rs](file:///Users/ayushjaiswal/Desktop/video-streaming-service%20/crates/stream-core/src/config.rs) assumes long-lived containers polling SQL every `500 ms` (`DEFAULT_POLL_INTERVAL_MS`) and spawning local `ffmpeg` / `shaka-packager`.
* External developers cannot attach:
  * **Kubernetes (`EKS`):** Dispatching heavy jobs as ephemeral `batch/v1 Job` pods with dedicated CPU/GPU limits & spot tolerations, or auto-scaling workers via KEDA on queue depth.
  * **AWS `ECS` / Fargate:** Running API on Fargate and bursting heavy 4K transcodes onto EC2 GPU/Spot tasks (`nvenc`).
  * **Managed/External Transcoders:** Pluggable `TranscodeEngine` attachment targeting AWS Elemental MediaConvert, Cloudflare Stream, or remote gRPC/HTTP GPU workers.

#### 5. Limited Cloud Provider Adapters ("Multi-Cloud" Is Only Half-Built)
* **`StorageBackendKind`** (`Local | S3`): `Apache OpenDAL` already has native connectors for **Azure Blob Storage (`azblob`)**, **Google Cloud Storage (`gcs`)**, and **WebDAV/HTTP**, yet `stream-core` and `stream-storage` restrict backend selection to `Local` and `S3`.
* **`JobQueue`** (`SQLite | Postgres` polling): There is no broker adapter for **AWS SQS**, **Azure Service Bus**, **GCP Pub/Sub**, **NATS JetStream**, or **Redis Streams**, which external teams already run in production.
* **`EdgeUrlSigner`** (`NoopEdgeUrlSigner` only): Missing built-in signers for **S3/R2 Presigned GET**, **AWS CloudFront Signed URLs**, **Cloudflare Signed Tokens (Workers/HMAC)**, and **Azure Blob SAS**.

#### 6. Startup-Only Immutable Config vs Declarative Manifest + UI Control Plane
* `AppConfig` (`figment` TOML/env) is read once at `main()` startup and frozen. Adding/swapping a queue, CDN signer, auth IdP (`OIDC`), profile ladder, or storage tier requires editing TOML + restarting processes, rather than loading a versioned **Platform Attachment Manifest** (stored in DB/control plane and hot-synced across nodes).

---

### Medium-Severity Operational & UX Flaws

7. **Orphaned R2/S3 Multipart Uploads on Crash:** If a server is killed (`SIGKILL`/OOM) mid-`PUT` or mid-`PATCH`, in-flight S3/R2 multipart parts remain billed unless a bucket lifecycle rule (`AbortIncompleteMultipartUpload`) or background reaper (`ListMultipartUploads` sweep) cleans them up.
8. **No Codec Pass-Through / Remux Fast-Path:** Compliant H.264/AAC sources still run full decode + re-encode (`libx264`), consuming full vCPU even when a developer only needs container packaging (`mp4 -> CMAF`).
9. **Opaque Sub-Stage Progress in UI/API:** `videos.progress_pct` stays at `0%` throughout remote `stage_source` downloads, `ffprobe`, packaging, and R2 artifact upload—only advancing during `ffmpeg` encoding (`5%..99%`). Users see `"processing 0%"` for minutes on remote object stores and think the pipeline froze.
10. **Manifest Cache Lacks Shared Cross-Pod Invalidation:** Without Redis Pub/Sub or Postgres `LISTEN/NOTIFY` cache invalidation, `DELETE` or profile changes leave stale manifests on peer API pods until TTL expiration.

---

## Part 2 — Solving the Cloudflare R2 / Multi-Cloud Cost Trap

Look closely at **how bandwidth flows should work** vs how they work today:

| Phase | Today (Expensive Proxy Model) | Target (Zero-Proxy Edge Data Plane) | Savings |
| :--- | :--- | :--- | :--- |
| **1. Upload** | Browser → API Server → Object Store *(2x server NIC + staging hop)* | Browser → **Direct Presigned PUT / S3 Multipart** straight to R2/S3/Azure (`PUT /v1/uploads/{id}` remains opt-in fallback) | **100% API ingress bandwidth saved** |
| **2. `tus` Assembly** | API downloads all staged chunks from R2 and re-uploads them | **Server-side Multipart Copy (`UploadPartCopy`)** inside R2/S3 (0 bytes leave object store) | **100% assembly traffic saved** |
| **3. Source Pull (`stage_source`)** | 64 KiB sequential HTTP Range loops (934 RTTs/58 MB) across WAN | **Single-stream GET** (or concurrent 8 MiB ranges) **co-located in same region/cloud as bucket**, OR remote worker pool running beside the bucket | **50x–100x faster download; $0 cross-cloud egress when worker runs in-region** |
| **4. Media Output** | Writes CMAF segments + permanently retains raw file by default | Clean up raw source immediately (`delete_raw_after_ready: true` option) + Single-File CMAF byte-range (cuts Class A `PUT` requests on R2 by ~10x) | **~40–60% storage & R2 PutObject ops saved** |
| **5. Playback** | Viewer ← API Server ← R2 *(EC2 pays AWS egress on every stream!)* | **Direct-to-Edge Signed Redirect / Presigned URL / Cloudflare Worker Edge Cache** (`Viewer ← R2/CDN` directly; API only validates token & serves tiny rewritten `master.m3u8` / signed URLs!) | **~99% playback bandwidth offloaded from compute servers** |

> **Key Architectural Rule:** Compute (`API` + `Worker`) should **only touch raw media bytes once** (during transcoding, ideally co-located in the same cloud/region as the target bucket, or via ephemeral worker attachments), and **never proxy client uploads or viewer video segments**.

---

## Part 3 — Target Architecture: "The Core Box + External Attachments"

Think of the platform as a **portable Core Box** with strict internal invariants (state machine, ABR planner, idempotency, CMAF rules, tenant isolation, observability), surrounded by **hot-pluggable External Attachments** configured via **either an Admin Control-Plane UI or a Declarative Attachment Manifest (`stream-manifest.yaml` / `JSON`)**.

```text
+===========================================================================+
|                 CONTROL PLANE (Admin UI  <──▶  Manifest YAML/JSON)        |
|   Encrypted Secrets (KMS) · Versioned Configs · Audit Log · Health Probe  |
+====================================+======================================+
                                     │ syncs via Control Plane DB + NOTIFY
                                     ▼
+===========================================================================+
|                        THE IMMUTABLE CORE BOX                             |
|  · Upload State Machine & Idempotency   · Media Inspector & ABR Planner   |
|  · Job Lease & Crash Recovery Rules     · CMAF / HLS / DASH Spec Engine   |
|  · Tenant Isolation & Auth Enforcement  · Sub-stage Telemetry & Metrics   |
+===+===========+===========+===========+===========+===========+===========+
    │           │           │           │           │           │
    ▼           ▼           ▼           ▼           ▼           ▼
[Storage]   [Compute]   [Queue/Bus]  [Metadata]  [Edge/CDN]  [Secrets/IdP]
```

### The 7 Pluggable External Attachment Contracts

Developers bring their preferred cloud or self-hosted providers by attaching adapters through the **Manifest** or **Admin UI** without touching a line of Core Box code:

| Attachment Slot | Supported External Options (Dynamic) | What the Developer Supplies |
| :--- | :--- | :--- |
| **1. `compute`** *(Deployment & Execution)* | • `embedded` (all-in-one EC2/VM)<br>• `ecs` (AWS Fargate / EC2 tasks)<br>• `eks` (Kubernetes API + KEDA Job pods)<br>• `remote_worker` (GPU spot pool pulling jobs)<br>• `managed_api` (AWS MediaConvert / Cloudflare Stream) | Mode, cluster/queue target, CPU/GPU preset (`nvenc`, `videotoolbox`, `cpu`), concurrency, disk quota watermark, auto-scale policy |
| **2. `storage_profiles[]`** *(Multi-Provider, Per-Tenant)* | • `local` (EC2/PVC disk)<br>• `s3` (AWS S3 / MinIO / Wasabi / DigitalOcean)<br>• `r2` (Cloudflare R2 — uniform 8 MiB multipart)<br>• `azure_blob` (Azure Blob Storage)<br>• `gcs` (Google Cloud Storage) | Profile name, provider, endpoint, bucket/container, credentials (encrypted via `secrets`), `upload_mode` (`direct_presigned` vs `proxy`), `delete_raw_after_ready` |
| **3. `edge_delivery`** *(Zero-Proxy Playback)* | • `proxy` (origin fallback via `/streams`)<br>• `presigned_redirect` (S3/R2/Azure SAS redirect)<br>• `cloudfront_signed` (CloudFront Key-Pair)<br>• `cloudflare_token` (Workers HMAC/edge cache) | Public/CDN domain, signing key reference, TTL, segment redirect toggle |
| **4. `metadata_store`** *(Cluster Control State)* | • `sqlite` (single-node dev/edge)<br>• `postgres` (RDS / Cloud SQL / Neon / Aurora) | Connection URI (pool sizes, TLS mode, read-replica URI for catalog queries) |
| **5. `job_queue`** *(Async Dispatch)* | • `sql_poll` (Postgres `LISTEN/NOTIFY` + SQLite)<br>• `sqs` (AWS SQS)<br>• `redis_streams` / `nats` / `service_bus` | Broker endpoint, queue/topic name, visibility lease timeout, DLQ policy |
| **6. `secrets_kms`** *(Credential Encryption)* | • `local_aead` (AES-256-GCM master key via env/file)<br>• `aws_kms` / `aws_secrets_manager`<br>• `azure_key_vault` / `gcp_kms` / `hashicorp_vault` | KEK / KMS Key ARN or Vault path so **zero raw secrets** ever sit in DB or `r2-runtime.json` |
| **7. `auth_idp`** *(Auth & RBAC)* | • `api_key` (multi-tenant keys)<br>• `jwt_hs256`<br>• `oidc_jwks` (Cognito, Auth0, Clerk, Keycloak) | Issuer URL, JWKS URI, audience, tenant claim mapping, admin bootstrap secret |

---

### Example Declarative Attachment Manifest (`stream-manifest.yaml`)

An external developer can export, version-control in Git, or paste this exact manifest into the **Admin UI** (`Apply Manifest`)—or configure each card visually—and every API/Worker node converges onto the same topology:

```yaml
apiVersion: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-hybrid-r2-eks
spec:
  compute:
    topology: eks # embedded | ecs | eks | remote_worker
    api:
      replicas: 3
      stateless_cache: redis # local | redis
    worker:
      executor: kubernetes_job # local_subprocess | ecs_task | kubernetes_job | mediaconvert
      accel: nvenc
      max_concurrent_jobs: 4
      min_free_staging_gb: 20

  metadata_store:
    provider: postgres
    url_secret: secret://vault/stream/postgres-url

  job_queue:
    provider: sqs # sql_poll | sqs | nats | redis_streams
    queue_url: https://sqs.us-east-1.amazonaws.com/123456789/transcode-jobs

  secrets_kms:
    provider: aws_kms
    key_id: arn:aws:kms:us-east-1:123456789:key/abcd-1234

  storage_profiles:
    - id: ec2-legacy
      provider: local
      local_root: /data/storage
      default_for_new_uploads: false
    - id: cf-r2-primary
      provider: r2
      bucket: video-streaming-prod
      endpoint: https://<account_id>.r2.cloudflarestorage.com
      credentials_secret: secret://aws_kms/r2-creds-encrypted
      upload_mode: direct_presigned # skips API hop!
      delete_raw_after_ready: true
      default_for_new_uploads: true

  edge_delivery:
    cf-r2-primary:
      provider: cloudflare_signed # zero-egress playback!
      public_base_url: https://cdn.example.com
      signing_key_secret: secret://aws_kms/cf-hmac-secret
      url_ttl_secs: 300
```

---

## Part 4 — Prioritized Remediation Roadmap

### Phase 0 — Immediate Bandwidth & UX Fixes (Low Risk, Current Codebase)
1. **Fix `open_read_known_size` (`crates/stream-storage/src/lib.rs`):** Remove `.chunk(64 KiB)` when `self.backend == StorageBackendKind::S3` so worker downloads & API segment reads stream via a **single HTTP GET** (cuts a 58 MB R2 pull from ~4m40s down to ~1s).
2. **Switch `delete_raw_after_ready` default / UI toggle:** Surface `Delete raw source after ready` in the Upload/Storage settings to stop double-paying object storage.
3. **Sub-stage Worker Progress (`stage_detail`):** Track `downloading_source (0–10%)`, `probing (10%)`, `encoding (10–90%)`, `packaging (92%)`, `uploading_artifacts (92–99%)`, `ready (100%)` so users never see `processing 0%` during WAN downloads or packaging.
4. **S3/R2 Direct Presigned PUT + `UploadPartCopy`:** Expose `upload_strategy: "presigned"` in `web/app.js` for S3/R2 direct browser-to-bucket uploads (eliminating Hop 1 + Hop 2 through EC2), and use OpenDAL/S3 server-side `copy_from` (`UploadPartCopy`) when assembling staged `tus` parts.

### Phase 1 — Eliminate Playback Proxy & Lock Security
5. **Real `EdgeUrlSigner` Implementations:** Implement `S3PresignedUrlSigner`, `CloudFrontSigner`, and `CloudflareTokenSigner` behind `EdgeUrlSigner` so `redirect_segments_to_public_url` works safely with **private** buckets (`Viewer ← CDN/R2` directly, zero EC2 playback egress).
6. **Encrypt Stored Provider Credentials + Require Admin Bootstrap Auth:** Encrypt runtime storage secrets with an envelope KEK (`STREAM_MASTER_KEY` / KMS) before persisting, block unauthenticated access to `/v1/storage/*` in production presets (`admin_bootstrap_token`), and log every storage/config change to an `audit_events` table.
7. **Pin DNS on Outbound Requests (Anti-Rebinding SSRF):** Replace pre-flight URL checks with a custom `reqwest::dns::Resolve` validator that enforces public IP checks at actual socket connection time.

### Phase 2 — Cluster-Ready Shared Control Plane (Multi-Node ECS/EKS)
8. **Move `StorageResolver` State into Database (`storage_profiles` table) + Notify Bus:** Replace local `data/r2-runtime.json` with encrypted `storage_profiles` rows in Postgres/SQLite + `LISTEN/NOTIFY` (or Redis Pub/Sub) so every API and Worker pod hot-reloads storage attachments atomically.
9. **Add Shared Cache / Rate-Limit / Cancel Adapters:** Add optional Redis adapter for `ManifestCache`, `ReadyStatusCache`, `TokenBucketRateLimiter`, and immediate cross-pod worker cancellation.
10. **Free-Disk Watermark & Lifecycle Cleanup:** Check available bytes in `raw_staging_dir` before claiming jobs, and document/automate R2/S3 `AbortIncompleteMultipartUpload` lifecycle rules.

### Phase 3 — True Multi-Cloud & "Core Box + Manifest" Platform
11. **Multi-Cloud Adapters via `OpenDAL`:** Enable `services::Azblob` (Azure Blob) and `services::Gcs` (Google Cloud Storage) in `stream-storage` using the exact same `StorageBackend` trait.
12. **Pluggable Compute & Broker Adapters:** Abstract `JobDispatcher` / `TranscodeEngine` to support `ecs_task`, `kubernetes_job` (`EKS`), `sqs`, `nats`, and managed transcoders.
13. **Manifest Import/Export (`POST /v1/admin/manifest`) + Admin Schema UI:** Let developers paste or upload `stream-manifest.yaml` (or configure via UI), validate connectivity + permissions with dry-run probes, encrypt secrets via their attached KMS, and apply atomically across the cluster.
