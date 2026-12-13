# 00 — Prerequisites, GitHub Images, PostgreSQL Guide & Execution Flow

If you are arriving at **Video Streaming Service** for the first time and want to deploy and integrate it into your own application across any cloud or container orchestrator (AWS ECS, Kubernetes EKS/GKE/AKS, VMs/Docker Compose, Cloudflare R2, or hybrid), start here.

---

## 1. All Official Prebuilt GitHub Container Images (GHCR)

Repository: **<https://github.com/Ayushkumar0602/video-streaming-service>**  
Supported architectures: **`linux/amd64` and `linux/arm64`** (non-root UID/GID `10001:10001`).

| Image Target | GitHub Packages URL & Pull URI | Entrypoint / Port | Includes Media Tools (`ffmpeg`/`shaka`)? | Role |
| :--- | :--- | :--- | :--- | :--- |
| **`control-plane`** | **Package:** <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-control-plane><br>**Pull:** `ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main` | `stream-control-plane`<br>Port `8080` (optional admin `9090`) | No (lean API + `/app/web/` Studio & Admin UI) | Ingest APIs, `/admin/`, RBAC, BYOS profiles, DB migrations, worker control API (`/v1/internal/workers/*`), maintenance sweeps |
| **`playback`** | **Package:** <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-playback><br>**Pull:** `ghcr.io/ayushkumar0602/video-streaming-service-playback:main` | `stream-playback`<br>Port `8080` | No (lean edge streaming server) | HLS `master.m3u8`, MPEG-DASH `manifest.mpd`, `/watch/{id}`, `playback-session`, CDN/S3 signed URL generation |
| **`worker`** | **Package:** <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-worker><br>**Pull:** `ghcr.io/ayushkumar0602/video-streaming-service-worker:main` | `stream-worker`<br>No inbound port in `worker` mode (`8080` in `worker-http`) | **Yes** (`ffmpeg`, `ffprobe`, Shaka `packager`) | Sandboxed media probing, GPU/CPU H.264 encoding, CMAF packaging, poster & sprite thumbnails |
| **`all-in-one`** | **Package:** <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-all-in-one><br>**Pull:** `ghcr.io/ayushkumar0602/video-streaming-service-all-in-one:main` | `stream-server`<br>Port `8080` | **Yes** | Unified dev/MVP container combining Control Plane + Playback + Embedded Worker |

```bash
# Pull all 4 images (pin `:sha-<commit>` or release tags `:vX.Y.Z` for immutable production rollouts)
docker pull ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main
docker pull ghcr.io/ayushkumar0602/video-streaming-service-playback:main
docker pull ghcr.io/ayushkumar0602/video-streaming-service-worker:main
docker pull ghcr.io/ayushkumar0602/video-streaming-service-all-in-one:main
```

> **Container `command`/`args` Rule:** All 4 images bake `ENTRYPOINT` into the image (`stream-worker`, `stream-control-plane`, etc.). When overriding args in ECS/Kubernetes, pass **only CLI flags** (e.g. `args: ["--mode", "worker"]`), NEVER repeat the binary name!

---

## 2. Complete Prerequisites Checklist

### Required Infrastructure Dependencies
1. **Database (Multi-Node / Production):** **PostgreSQL 14–16** (`16.x` recommended, TLS `?sslmode=require` enabled). *(Single-node dev/test can use embedded SQLite: `sqlite://./data/stream.db?mode=rwc`.)*
2. **Object Storage:** One of:
   - **AWS S3** (private bucket + Block Public Access + Bucket CORS + SSE-KMS or SSE-S3)
   - **Cloudflare R2** (`https://<account_id>.r2.cloudflarestorage.com`)
   - **Google Cloud Storage (GCS)** / **Azure Blob Storage** / **MinIO** (`allow_private_endpoints = true` for MinIO in private VPC)
   - *(Local dev can use `local` filesystem `./data/storage`.)*
3. **DNS / Ingress / Load Balancer (3-Plane Mode):** Layer-7 HTTP/HTTPS reverse proxy (AWS ALB, Nginx, Envoy, Kubernetes Ingress, or Traefik) capable of path-based routing between Control Plane and Playback Plane.
4. **Optional Cache / Queue / Identity Extensions:**
   - **Identity Provider (if `auth.mode = "oidc"`):** AWS Cognito, Auth0, Okta, Keycloak, or Entra ID emitting RS256 JWKS.
   - **Queue Wakeups (`[queue].backend = "redis_streams"`):** Redis `7.x` (`rediss://` TLS recommended) when scaling past ~50 workers.
   - **External KMS (`[kms]`):** HashiCorp Vault Transit or AWS KMS (`aws_kms_http`) if not using local `STREAM_MASTER_KEY`.
5. **Local CLI / Developer Workstation Tools:** `docker`, `psql` (`postgresql-client`), `openssl`, `curl`, `jq`, and optionally `aws` CLI / `kubectl` / `terraform` / Rust toolchain (if compiling `streamctl` or binaries from source).

### Cryptographic Key & Secret Generation (Run Before Boot)
```bash
# 1. Master AEAD key — MUST be exact 64 hex chars OR 44-char base64 of 32 bytes!
#    (NEVER use arbitrary 64-char passwords — they decode to 48 bytes and fail boot!)
export STREAM_MASTER_KEY="$(openssl rand -hex 32)"

# 2. Worker control shared secret (>= 32 bytes, isolated from webhooks & JWT secrets)
export STREAM_WORKER_CONTROL_TOKEN="$(openssl rand -hex 32)"

# 3. Signed playback URL / cookie HMAC secret (>= 32 bytes)
export STREAM_AUTH__PLAYBACK_SIGNING_SECRET="$(openssl rand -hex 32)"

# 4. Initial operator bootstrap token (accesses /admin/ & /v1/admin/* in any auth mode)
export STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN="$(openssl rand -hex 24)"
```

---

## 3. Every PostgreSQL Setup, Schema & Diagnostic Command

### 3.1 Provision Database & Least-Privilege Role (`psql`)
Run once as Postgres superuser (e.g., `postgres` or RDS master user):
```sql
-- 1. Create dedicated application role and database
CREATE ROLE stream_app WITH LOGIN PASSWORD 'REPLACE_WITH_STRONG_PASSWORD';
CREATE DATABASE video_streaming OWNER stream_app ENCODING 'UTF8';

-- 2. Lock down public schema and verify extensions/permissions
\c video_streaming
GRANT ALL PRIVILEGES ON DATABASE video_streaming TO stream_app;
GRANT ALL ON SCHEMA public TO stream_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO stream_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO stream_app;
```

Connection string format (`STREAM_DATABASE__URL`):
```bash
# Managed cloud Postgres (RDS / CloudSQL / Neon / Supabase) with TLS enforced:
export STREAM_DATABASE__URL="postgres://stream_app:REPLACE_WITH_STRONG_PASSWORD@pg-host.internal:5432/video_streaming?sslmode=require"

# Local / private Docker Compose Postgres without TLS:
export STREAM_DATABASE__URL="postgres://stream_app:REPLACE_WITH_STRONG_PASSWORD@127.0.0.1:5432/video_streaming"
```

> **Critical Startup Order:** **`stream-control-plane` runs automatic schema migrations (`PG_MIGRATOR`) on startup**, whereas `stream-playback` and `stream-worker` do **not** run migrations (`stream-playback` only checks DB connectivity & `LISTEN stream_control_events`). Always boot `stream-control-plane` first against a fresh database! For cross-region `stream-playback` replicas, set `STREAM_DATABASE__ACQUIRE_TIMEOUT_SECS="15"`.

### 3.2 Complete PostgreSQL Table Reference (18 Core Tables)

| Table | Purpose |
| :--- | :--- |
| `videos` | Asset catalog (`id`, `tenant_id`, `status`, `progress_pct`, `stage_detail`, `hls_master_key`, `dash_manifest_key`, `storage_location`, `encryption_mode`, etc.) |
| `upload_sessions` | Active/completed upload sessions (`id`, `video_id`, `total_bytes`, `received_bytes`, `completed`, `in_flight_expires_at`) |
| `upload_parts` | Uploaded part tracking for resumable multipart/TUS sessions |
| `renditions` | Output HLS/DASH ABR tracks per video (`video_id`, `profile_name`, `codec`, `bitrate_kbps`, `playlist_key`, `size_bytes`) |
| `jobs` | Transcode job queue & DAG state (`id`, `video_id`, `status`, `attempts`, `claimed_by`, `lease_expires_at`, `job_kind`, `parent_job_id`, `chunk_index`, `chunk_meta_json`) |
| `worker_heartbeats` | Live & stale worker registry (`worker_id`, `hostname`, `executor_kind`, `accel`, `active_jobs`, `max_concurrent_jobs`, `free_staging_bytes`, `last_heartbeat_at`) |
| `execution_logs` | Cluster-wide structured worker/dispatch/job execution log entries |
| `storage_profiles` | Encrypted BYOS / multi-cloud storage configurations (`id`, `tenant_id`, `provider`, `bucket`, `upload_mode`, `edge_delivery`) |
| `tenant_quotas` | Per-tenant and `"*"` global admission limits (`max_storage_bytes`, `max_concurrent_uploads`, `max_active_jobs`, `max_video_duration_secs`, `max_source_pixels`) |
| `runtime_policies` | Active live cluster policy JSON snapshots (`media_defaults`, `abr_player`, `edge_delivery`, `retention`, `security`) |
| `deployment_manifests` | Immutable GitOps manifest revision history & checksums |
| `auth_policy_state` | Hot-reloaded runtime authentication configuration (`mode`, `oidc_jwks_uri`, encrypted secrets) |
| `api_keys` | SHA-256 hashed dynamic RBAC API keys (`key_prefix`, `roles`, `tenant_id`, `expires_at`, `revoked_at`) |
| `idempotency_keys` | Cached tenant-scoped `POST /v1/videos` idempotent responses |
| `webhook_outbox` | Transactional outbox for `video.ready` / `video.failed` deliveries & dead-letters |
| `deletion_jobs` | Asynchronous storage purge queue for deleted videos and aborted uploads |
| `audit_events` | Immutable security & configuration change audit trail |
| `maintenance_leases` | Distributed leader election locks for `MaintenanceCoordinator` (`15s` sweep intervals) |

### 3.3 Production & Debugging `psql` Commands

```bash
# Connect interactively
psql "$STREAM_DATABASE__URL"
```

```sql
-- 1. Check applied SQLx migrations & active LISTEN/NOTIFY listeners
SELECT version, description, success, installed_on FROM _sqlx_migrations ORDER BY version;
SELECT pid, usename, application_name, state, query FROM pg_stat_activity WHERE datname = 'video_streaming';

-- 2. Inspect queue depth, active leases & stuck/failed transcode jobs
SELECT status, job_kind, COUNT(*) AS cnt, MIN(created_at) AS oldest
FROM jobs GROUP BY status, job_kind ORDER BY status;

SELECT id, video_id, job_kind, status, attempts, claimed_by, lease_expires_at, last_error
FROM jobs WHERE status IN ('queued', 'running', 'failed', 'dead')
ORDER BY updated_at DESC LIMIT 25;

-- 3. Inspect live vs stale workers & free staging disk space
SELECT worker_id, hostname, executor_kind, accel, active_jobs, max_concurrent_jobs,
       ROUND(free_staging_bytes / 1073741824.0, 2) AS free_gib,
       NOW() - last_heartbeat_at AS heartbeat_age
FROM worker_heartbeats ORDER BY last_heartbeat_at DESC;

-- 4. Track upload sessions & spot stalled/unfinalized uploads
SELECT u.id AS upload_id, u.video_id, v.title, u.received_bytes, u.total_bytes, u.completed, u.updated_at
FROM upload_sessions u JOIN videos v ON v.id = u.video_id
WHERE u.completed = FALSE ORDER BY u.updated_at DESC LIMIT 25;

-- 5. Compute storage usage per tenant & check configured quotas
SELECT COALESCE(tenant_id, '<global>') AS tenant, COUNT(*) AS videos,
       SUM(COALESCE(duration_secs, 0)) AS total_duration_secs
FROM videos WHERE status != 'deleted' GROUP BY tenant_id;
SELECT * FROM tenant_quotas;

-- 6. Inspect webhook outbox failures & pending async object deletions
SELECT id, video_id, event_type, status, attempts, last_error, next_attempt_at
FROM webhook_outbox WHERE status != 'delivered' ORDER BY updated_at DESC LIMIT 25;

SELECT id, video_id, status, attempts, last_error FROM deletion_jobs
WHERE status != 'completed' ORDER BY updated_at DESC LIMIT 25;

-- 7. Emergency manual lease release (prefer Control Plane API `POST /v1/admin/jobs/{id}/retry`!)
UPDATE jobs SET status = 'queued', claimed_by = NULL, lease_expires_at = NULL, next_run_at = NOW()
WHERE id = 'JOB_ID_HERE' AND status IN ('failed', 'dead');

-- 8. Inspect recent audit events & active leader lock
SELECT created_at, actor, action, target_type, target_id FROM audit_events ORDER BY created_at DESC LIMIT 30;
SELECT * FROM maintenance_leases;
```

```bash
# Backup & Restore PostgreSQL cleanly
pg_dump "$STREAM_DATABASE__URL" -Fc -f "vss-backup-$(date +%Y%m%d).dump"
pg_restore --clean --if-exists -d "$STREAM_DATABASE__URL" "vss-backup-YYYYMMDD.dump"
```

---

## 4. Master Step-by-Step Execution Flow (Day-0 to First Live Stream)

Follow this exact sequence in **every environment** (ECS, EKS, VMs, or multi-cloud):

| Step | Action | Why Order Matters / Success Signal |
| :--- | :--- | :--- |
| **Step 1** | **Generate 32-byte keys & secrets** | Generate `STREAM_MASTER_KEY` (`openssl rand -hex 32`), `STREAM_WORKER_CONTROL_TOKEN`, `STREAM_AUTH__PLAYBACK_SIGNING_SECRET`, `STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN` in Secrets Manager / Vault / K8s Secrets. |
| **Step 2** | **Provision PostgreSQL + Object Storage + CORS** | Create `video_streaming` DB & role; create private S3/R2/GCS/AzBlob bucket with Block Public Access, lifecycle multipart abort (`1 day`), and browser CORS (`PUT`/`GET`/`HEAD`, `ExposeHeaders: ["ETag"]`). |
| **Step 3** | **Deploy `stream-control-plane` First** | Migrates DB schema (`_sqlx_migrations`), binds `:8080`, passes `GET /healthz/ready` (`200 OK`). Must share identical `STREAM_MASTER_KEY` + signing secrets with Playback. |
| **Step 4** | **Apply Quotas, RuntimePolicy & Storage Profile** | Use `X-Admin-Token` (`streamctl apply -f cluster.yaml`) to configure `TenantQuota` (`"*"`), `abr_player.direct_segment_uris`, `edge_signing_mode`, and verify bucket CORS (`verify-playback`). |
| **Step 5** | **Deploy `stream-playback` & Configure Path Routing** | Connects to same Postgres DB, `STREAM_MASTER_KEY`, `[kms]`, & S3; configure ALB/Nginx/Ingress so all `/streams/*` (including `/streams/*/encryption.key`) + `/watch/*` go to `stream-playback`. Verify `GET /healthz` (`mode: "playback"`). |
| **Step 6** | **Deploy `stream-worker` (`--mode worker` or `worker-once`)** | Pass ONLY `STREAM_CONTROL_PLANE_URL`, `STREAM_WORKER_CONTROL_TOKEN`, and container flags `["--mode", "worker"]`. Verify worker appears in `GET /v1/admin/workers` (`is_stale: false`). |
| **Step 7** | **Verify Authentication & Upload Smoke Test** | Verify `GET /v1/admin/auth/whoami`, initialize upload (`POST /v1/videos`), PUT file directly to S3, call `POST /v1/uploads/{id}/complete`, watch job finish via `GET /v1/videos/{id}`. |
| **Step 8** | **Verify Zero-Hop Playback & Load Readiness** | Fetch `GET /streams/{id}/master.m3u8?token=...` from **Playback host**, confirm `206 Partial Content` on S3/CDN segment URLs, run `scripts/benchmark_transcode.py`, and enable Prometheus alerts on `/metrics`. |
