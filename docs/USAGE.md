# Video Streaming Service — Operator & Developer Usage Guide

> **Status: HISTORICAL GUIDE — SUPERSEDED (2026-12-02).** This early guide describes the older 3-target `uid=999` container layout and `v1alpha1` schema. The current 4-target non-root (`10001:10001`) 3-plane images (`control-plane`, `playback`, `worker`, `all-in-one`), `streamstudio.io/v1alpha2`, and canonical API/config docs live in [`usage-docs/README.md`](../usage-docs/README.md).

This guide covers deploying the legacy split container images, configuring storage, policies, and compute scaling declaratively, and integrating client applications.

> See also: [`DEPLOYMENT_RECIPES.md`](./DEPLOYMENT_RECIPES.md) (EC2+EC2, EC2+ECS, EKS+KEDA, EC2+Functions, Prometheus/Grafana) and [`MANIFEST_REFERENCE.md`](./MANIFEST_REFERENCE.md) (`streamstudio.io/v1alpha1` schema).

---

## 1. Container Images & Runtime Modes

The multi-stage [`Dockerfile`](../Dockerfile) builds three non-root (`uid=999(stream)`) runtime images from `debian:bookworm-slim`:

| Target / Image | Default Command | Included Tools & Assets | Use Case |
|---|---|---|---|
| **Control Plane**<br>`ghcr.io/ayushkumar0602/video-streaming-service-control-plane` | `stream-server --config /etc/stream/stream.toml --mode api` | `stream-server`, `streamctl`, `/app/web/` (`/` studio + `/admin/` console) | Always-on HTTP API, upload coordination, manifest delivery, key endpoint, `/admin` UI. **Does not bundle `ffmpeg` or `packager`.** |
| **Stateless Worker**<br>`ghcr.io/ayushkumar0602/video-streaming-service-worker` | `stream-server --config /etc/stream/stream.toml --mode worker` | `stream-server`, `ffmpeg`, `ffprobe`, Shaka `packager` (`/opt/shaka/` + `/usr/local/bin/packager`) | On-demand or pooled transcoding nodes. **Does not bundle `streamctl` or `/app/web/`.** |
| **All-in-One**<br>`ghcr.io/ayushkumar0602/video-streaming-service-all-in-one` | `stream-server --config /etc/stream/stream.toml` | Control plane + worker + `streamctl` + `/app/web/` | Local dev, single-VM Docker Compose, or testing. |

### Execution Modes (`--mode`)
- `--mode api`: HTTP control plane + playback redirects/proxying only (`worker_enabled = false`).
- `--mode worker`: Continuous queue worker loop (`SKIP LOCKED` + Postgres `LISTEN/NOTIFY` or SQLite polling).
- `--mode worker-once --claim-next`: Serverless / ephemeral job mode — claims one pending job, transcodes & uploads artifacts, deletes raw source if enabled, and **exits `0`**. Exits `0` immediately when the queue is empty.
- `--mode worker-once --job-id <ID>`: Runs one explicit job ID (for push dispatchers) and exits `0`.
- `--mode all`: Combined API + embedded worker pool.

---

## 2. Environment Variables & Secrets (Bring Your Own Infra)

Images contain **zero hardcoded database URLs, storage credentials, or keys**. Any setting in [`stream.example.toml`](../stream.example.toml) is overridable via `STREAM_<SECTION>__<KEY>` (note double underscore `__` between section and key).

### Required Production Environment Variables

| Variable | Applies To | Description |
|---|---|---|
| `STREAM_MASTER_KEY` | Both API & Worker | **Required shared 32-byte key** (64-char hex, e.g. `openssl rand -hex 32`, or base64-encoded 32 bytes). Encrypts/decrypts storage credentials stored in Postgres and derives per-video AES-128 keys consistently across API & workers. |
| `STREAM_DATABASE__URL` | Both API & Worker | `postgres://user:pass@host:5432/db` (or `sqlite:///data/stream.db?mode=rwc` for single-node dev). |
| `STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN` | Control Plane | Secret token (`>= 16` chars) authenticating `/admin*`, `/v1/admin*`, `/v1/storage*`, `/v1/audit*`, and `streamctl`. |
| `STREAM_SECURITY__ADMIN_LISTEN_ADDR` | Control Plane | Optional private admin bind (e.g. `0.0.0.0:9090`). Combine with `STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN=false` so `:8080` returns `404` on all admin/UI routes. |
| `STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN` | Control Plane | Set `false` when separating public player/API traffic from the admin portal. |
| `STREAM_SECURITY__HARDENED` | Control Plane | Set `true` in production to enforce `STREAM_MASTER_KEY` and strict auth checks at startup. |
| `STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL` | Control Plane & Worker | Set `true` for object storage so viewers receive `307 Temporary Redirect` to presigned S3/R2 or signed CDN URLs (direct edge offload, zero segment egress through API pods). |
| `STREAM_TRANSCODER__ACCEL` | Worker | `auto`, `cpu` (`libx264`), `nvenc`, `qsv`, `vaapi`, or `videotoolbox`. Use `cpu` on standard cloud VMs/K8s Pods without GPUs. |
| `STREAM_AUTH__MODE` | Control Plane | `disabled` (dev only), `api_key`, or `jwt` (HS256 / OIDC JWKS). |

---

## 3. Declarative Setup Using `streamctl` & YAML Manifests

No rebuild or restart is required to attach S3/R2/GCS/Azure storage profiles or change ABR ladders, encryption, auth, or dispatch targets.

### Step 1: Start Postgres + Control Plane (Example Docker Split)

```bash
export STREAM_MASTER_KEY=$(openssl rand -hex 32)
export ADMIN_TOKEN="replace-with-strong-admin-token-32chars"

docker network create stream-net

docker run -d --name stream-pg --network stream-net \
  -e POSTGRES_USER=stream -e POSTGRES_PASSWORD=stream_pw -e POSTGRES_DB=stream \
  postgres:16-alpine

docker run -d --name stream-cp --network stream-net \
  -p 8080:8080 -p 127.0.0.1:9090:9090 \
  -e STREAM_DATABASE__URL="postgres://stream:stream_pw@stream-pg:5432/stream" \
  -e STREAM_MASTER_KEY="${STREAM_MASTER_KEY}" \
  -e STREAM_SERVER__HOST="0.0.0.0" \
  -e STREAM_SERVER__PORT="8080" \
  -e STREAM_SECURITY__ADMIN_LISTEN_ADDR="0.0.0.0:9090" \
  -e STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN="false" \
  -e STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN="${ADMIN_TOKEN}" \
  -e STREAM_SECURITY__HARDENED="true" \
  -e STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL="true" \
  ghcr.io/ayushkumar0602/video-streaming-service-control-plane:latest
```

### Step 2: Authenticate `streamctl`

`streamctl` is pre-installed inside `control-plane` (or build locally with `cargo build --release -p streamctl`):

```bash
streamctl login \
  --server http://127.0.0.1:9090 \
  --token "$ADMIN_TOKEN" \
  --context prod
```

### Step 3: Write Declarative Manifests

Put modular manifests in a directory (supports `${ENV_VAR}` interpolation at `apply` / `diff` time, so raw secrets stay out of Git):

#### `manifests/01-storage-s3.yaml` (`StorageProfile`)
```yaml
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: aws-prod
  environment: production
spec:
  id: aws-prod
  provider: s3 # s3 | r2 | azblob | gcs | local
  bucket: my-video-bucket
  region: us-east-1 # "auto" for Cloudflare R2
  # endpoint: https://<account-id>.r2.cloudflarestorage.com
  # public_base_url: https://cdn.example.com
  upload_mode: direct_presigned # direct_presigned | proxy
  edge_delivery: presigned # presigned | public_url | proxy
  delete_raw_after_ready: true
  is_default_upload: true
  enabled: true
  access_key_id: "${AWS_ACCESS_KEY_ID}"
  secret_access_key: "${AWS_SECRET_ACCESS_KEY}"
```

#### `manifests/02-runtime-policy.yaml` (`RuntimePolicy`)
```yaml
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: default
  environment: production
spec:
  auth_idp:
    mode: jwt # disabled | api_key | jwt
    issuer: "https://auth.example.com/"
    jwks_uri: "https://auth.example.com/.well-known/jwks.json"
    audience: "video-api"
    tenant_claim: "tenant_id"
  media_defaults:
    profiles: ["360p", "480p", "720p", "1080p"]
    remux_if_compatible: true
    encryption_mode: aes128 # none | aes128
```

> **Note on Encryption & Packaging:**
> - With `encryption_mode: none`, Shaka Packager produces dual CMAF (`init.mp4` + `.m4s`/`media.mp4`) HLS + MPEG-DASH.
> - With `encryption_mode: aes128`, HLS outputs AES-128 encrypted MPEG-TS (`media.ts` / `seg_%05d.ts`) paired with dynamic `/streams/{video_id}/encryption.key` derived from `STREAM_MASTER_KEY`.

#### `manifests/03-dispatch.yaml` (`DispatchPolicy`)
```yaml
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: worker-dispatch
  environment: production
spec:
  topology: eks # embedded | ecs | eks | remote_worker
  worker_executor: kubernetes_job # embedded | kubernetes_job | ecs_task | external_webhook
  accel: cpu
  max_concurrent_jobs: 4
  k8s_namespace: stream
  worker_image: ghcr.io/ayushkumar0602/video-streaming-service-worker:latest
```

### Step 4: GitOps Diff, Apply, Probe & Blueprints

```bash
# Preview changes (exit code 0 = in sync, 2 = drift detected)
streamctl diff --exit-code -f ./manifests -R

# Atomically apply all manifests (validates & probes storage before mutating DB)
streamctl apply -f ./manifests -R

# Verify object store connectivity (Put -> Get -> Delete)
streamctl storage test aws-prod

# Verify browser CORS & Range 206 playback against your player origin
streamctl storage verify-playback aws-prod --origin https://app.example.com

# Inspect cluster health, cost hints, queue, and immutable audit trail
streamctl get overview
streamctl get jobs
streamctl audit --limit 20

# Generate zero-secret deployment templates from live cluster config
streamctl blueprint k8s-scaledjob --out ./deploy/k8s.yaml
streamctl blueprint ecs-fargate --out ./deploy/ecs.json
streamctl blueprint docker-compose --out ./deploy/compose.yaml
streamctl blueprint systemd --out ./deploy/stream.service
streamctl blueprint env --out ./deploy/env.template

# Roll back DeploymentManifest revisions safely if needed
streamctl get revisions
streamctl rollback <revision_version>
```

---

## 4. Isolated `/admin/` Portal vs Public `/` Testing Studio

- **`http://<public-host>:8080/`**: Clean testing UI (`web/index.html`) strictly scoped to upload, progress polling, and HLS/DASH playback. Contains zero storage secrets, manifest editors, or admin controls.
- **`http://<admin-host>:9090/admin/`**: Self-contained operator console with:
  1. Bootstrap/JWT login gate
  2. Overview telemetry, queue depth, staging pressure, cost hints, and job Retry/Cancel actions
  3. Live SVG cluster topology map
  4. Storage & CORS Studio (`Test` + `Verify Playback` + generated S3/R2 bucket CORS JSON)
  5. Dispatch, Auth/OIDC, & Media policy controls
  6. Declarative Manifest Diff / Apply / Rollback view
  7. Immutable security audit trail
  8. Secret-free Setup Blueprints assistant

When `STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN=false`, requests to `/admin*`, `/v1/admin*`, `/v1/storage*`, and `/v1/audit*` on `:8080` return **`404 Not Found`**.

---

## 5. On-Demand Worker Patterns

### Kubernetes Ephemeral Job / KEDA ScaledJob
Run each worker pod once per queued item:
```yaml
args: ["--config", "/etc/stream/stream.toml", "--mode", "worker-once", "--claim-next"]
env:
  - name: STREAM_MASTER_KEY
    valueFrom: { secretKeyRef: { name: stream-secrets, key: master-key } }
  - name: STREAM_DATABASE__URL
    valueFrom: { secretKeyRef: { name: stream-secrets, key: database-url } }
  - name: STREAM_TRANSCODER__ACCEL
    value: "cpu"
```
Every `--claim-next` worker uses `ClusterStorageResolver` + Postgres/S3 credentials dynamically, executes one job, uploads outputs, deletes `raw/` if enabled, and exits `0` immediately (so zero idle compute stays running).

### Persistent Worker Pool (EC2 / Docker / ECS Service)
Run with the default `--mode worker` command (`STREAM_TRANSCODER__MAX_CONCURRENT_JOBS=2`). Multiple worker containers safely compete via Postgres `FOR UPDATE SKIP LOCKED` and wake immediately via `LISTEN/NOTIFY`.

---

## 6. Client Developer API Integration Guide

Base URL: your public control plane (`http://localhost:8080` or `https://api.example.com`).  
When `[auth].mode != "disabled"`, send `Authorization: Bearer <token>` or `X-Api-Key: <key>`.

### Option A: Direct Presigned Upload to Object Storage (Recommended for Scale)

Raw video bytes go straight from browser/mobile client to S3/R2/GCS — **zero upload bandwidth hits your API servers**.

```bash
FILE="sample.mp4"
BYTES=$(wc -c < "$FILE" | tr -d ' ')

# 1. Create video & obtain presigned PUT URL (`Upload-Length` header is required)
CREATE=$(curl -sf -X POST "https://api.example.com/v1/videos" \
  -H "Content-Type: application/json" \
  -H "Upload-Length: ${BYTES}" \
  -d '{
    "title": "My Video",
    "filename": "sample.mp4",
    "upload_strategy": "presigned"
  }')

VIDEO_ID=$(echo "$CREATE" | jq -r '.video_id')
UPLOAD_ID=$(echo "$CREATE" | jq -r '.upload_id')
PUT_URL=$(echo "$CREATE" | jq -r '.presigned_put.url')

# 2. Upload file bytes directly to object storage (S3/R2 expects PUT, not HEAD)
curl -sf -X PUT --upload-file "$FILE" "$PUT_URL"

# 3. Mark upload complete -> enqueues transcode job immediately
curl -sf -X POST "https://api.example.com/v1/uploads/${UPLOAD_ID}/complete"
```

### Option B: Resumable `tus` v1.0.0 Upload (API-Terminated)

Best when using local storage or cellular/unreliable uploads needing chunk resume:

```bash
BYTES=$(wc -c < "$FILE" | tr -d ' ')
META_NAME=$(printf "sample.mp4" | base64 | tr -d '\n')

UPLOAD_PATH=$(curl -si -X POST "https://api.example.com/v1/videos" \
  -H "Tus-Resumable: 1.0.0" \
  -H "Upload-Length: ${BYTES}" \
  -H "Upload-Metadata: filename ${META_NAME}" \
  | awk -F': ' 'tolower($1)=="location"{print $2}' | tr -d '\r')

# Optional resume check:
curl -sI "https://api.example.com${UPLOAD_PATH}" -H "Tus-Resumable: 1.0.0"

# Upload chunk(s):
curl -i -X PATCH "https://api.example.com${UPLOAD_PATH}" \
  -H "Tus-Resumable: 1.0.0" \
  -H "Content-Type: application/offset+octet-stream" \
  -H "Upload-Offset: 0" \
  --data-binary @"$FILE"
```

### Option C: 48-Hour Resumable Upload & Multipart Direct-to-Object-Store (`multipart_presigned`)

To resume interrupted uploads seamlessly across reloads or network drops, send `upload_fingerprint` (e.g., head+tail SHA-256 + file size) on `POST /v1/videos`.

- If a non-expired upload session exists for the same `(tenant_id, upload_fingerprint)` within the **48-hour** retention window (`upload_expiry_secs = 172800`), `POST /v1/videos` returns **`200 OK`** with `{ "resumed": true, "video_id": "...", "upload_id": "...", "upload_offset": <bytes>, "uploaded_parts": [...] }` and resets the sliding 48h TTL.
- For multi-GB S3/R2/Azure uploads with zero control-plane bandwidth, use `"upload_strategy": "multipart_presigned"`, request signed part URLs via `POST /v1/uploads/{upload_id}/parts` (`{ "part_number": 1 }`), `PUT` parts directly to object storage (recording the returned `ETag`), and pass `"parts": [{ "part_number": 1, "etag": "..." }]` to `POST /v1/uploads/{upload_id}/complete`.
- On `local` storage, `"upload_strategy": "multipart_presigned"` falls back automatically to TUS `PATCH /v1/uploads/{id}` resumption.
- Unfinished uploads exceeding 48 hours are automatically reaped by background workers (aborting orphan S3 multipart uploads and deleting temporary prefixes).

### YouTube-Grade Adaptive Bitrate (ABR) Playback

Fetch live player policy from **`GET /v1/videos/{video_id}/abr-config`** (or use [`web/abr-engine.js`](../web/abr-engine.js)):
- Excludes `< 64 KB` init/audio chunks and `307` CDN redirect TTFB latency via ResourceTiming transfer duration, preventing false low-bandwidth lock-in on high-speed links.
- Set `abr_player.direct_segment_uris: true` in `RuntimePolicy` to embed presigned segment URLs directly into playlists and avoid `307` hops altogether.

### Polling Readiness, Webhooks & Async Deletion Sub-Service

- **Metadata & progress:** `GET /v1/videos/{video_id}` returns `status` (`uploading` | `queued` | `processing` | `ready` | `failed` | `deleting`), `progress_pct`, `stage_detail`, `hls_url`, `dash_url`, `poster_url`, `storyboard_vtt_url`, and `renditions[]`.
- **Master HLS playlist:** `GET /streams/{video_id}/master.m3u8` (returns `HTTP 202 JSON` while processing, `HTTP 200` M3U8 once `ready`; supports `?profiles=360p,720p` subset filtering; cold misses coalesce cleanly via singleflight).
- **MPEG-DASH MPD (clear CMAF):** `GET /streams/{video_id}/manifest.mpd`.
- **Signed private playback tokens:** When `[auth].allow_public_streams = false`, append `?token=<hmac_token>` to player requests.
- **Webhook verification:** When `webhook_url` is provided on `POST /v1/videos` (or global `[webhooks].url`), verify `X-Stream-Signature: sha256=<hex>` computed as HMAC-SHA256 over `"{timestamp}.{raw_body}"`.
- **Atomic Deletion Sub-Service:** `DELETE /v1/videos/{video_id}` cancels active jobs, tombstones the video immediately (`404` on `/streams/*` + cache eviction across cluster pods), and queues durable cleanup into `deletion_jobs` purged asynchronously with exponential backoff (`5s`..`1h`).

---

## 7. On-Demand Prometheus + Grafana & HTTP Security Headers

- **Metrics Endpoints:** Control-plane exposes `/metrics` on `:9090` (or `admin_listen_addr`); workers expose optional `/metrics` when `STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR=0.0.0.0:9091` is set. Protect with `STREAM_OBSERVABILITY__METRICS_AUTH_TOKEN`.
- **Generate Ready-to-Run Stack:** `streamctl blueprint observability --target compose --out-dir ./observability` (or `--target k8s`) outputs `prometheus.yml`, provisioned datasources, and **2 Grafana JSON dashboards**.
- **Security Headers:** Dynamic Content-Security-Policy (`connect-src`/`media-src` derived from active `StorageProfile` endpoints + `csp_extra_media_origins`), `X-Content-Type-Options: nosniff`, `X-Frame-Options` / `frame-ancestors`, and conditional HTTPS-only `Strict-Transport-Security`.

---

## 8. Required Object-Store CORS Policy (for Direct Browser `307` Playback & Presigned `PUT`)

Configure this JSON CORS policy on S3/R2 (also copyable from `/admin/` -> Storage & CORS Studio -> `verify-playback` remediation):

```json
[
  {
    "AllowedHeaders": ["*", "Range"],
    "AllowedMethods": ["GET", "HEAD", "PUT", "POST"],
    "AllowedOrigins": ["https://your-app.example.com"],
    "ExposeHeaders": ["ETag", "Content-Range", "Accept-Ranges", "Content-Length"],
    "MaxAgeSeconds": 3600
  }
]
```

> **Troubleshooting tip:** If testing a redirected `.m4s`/`.ts` presigned `GetObject` URL with `curl`, always pass `-X GET -H "Range: bytes=0-63"` — do **not** use `curl -I` (`HEAD`), because S3 presigned `GetObject` URLs reject `HEAD` with `403 SignatureDoesNotMatch`.
