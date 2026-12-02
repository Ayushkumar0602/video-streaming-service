# 07 — Operations, Remote Workers, Admin UI & Production Traffic Test Runbook

This guide covers runtime observability, job/watchdog mechanics, remote serverless worker callbacks, the built-in Admin Web UI (`/admin/`), and a concrete pre-flight + real-traffic test checklist.

---

## 1. Health, Metrics & Diagnostics Endpoints

| Endpoint | Auth | Response | Notes |
| :--- | :--- | :--- | :--- |
| `GET /healthz/live` | Open | `200 OK` `{ "status": "alive" }` | Zero DB/storage I/O; use for K8s/ECS liveness probes. |
| `GET /healthz/ready` | Open | `200 OK` (`ready`) or `503` (`draining`/`unready`) | Checks graceful shutdown drain flag + bounded DB ping (`readiness_timeout_ms`). |
| `GET /healthz` | Open | Hardware & mode capability summary | Shows `mode`, `worker_enabled`, `storage_backend`, `ffmpeg_available`, `ffprobe_available`, `shaka_available`, `encoder`, `max_concurrent_jobs`, `profiles`. |
| `GET /metrics` | Optional Bearer (`metrics_auth_token`) | Prometheus text `0.0.4` | Exposes HTTP latency/status, upload bytes/resumption, queue/transcode metrics, cache hit ratios (`manifest`, `ready_status`), singleflight coalescing, dispatch failure counters. |
| `GET /v1/diagnostics/logs` | Admin | Ring-buffered structured JSON logs (`?limit=1..=500`, default `100`) | Admin-only; gated behind `admin_listen_addr` when `public_expose_admin = false`. |

---

## 2. Admin Operations & Stale Job Recovery

### `GET /v1/admin/overview`
Returns queue depths (`queued`, `running`, `failed`, `completed`, `cancelled`, `active_leases`, `oldest_queued_age_secs`), active/expired upload counts, video counts by state, `staging_pressure_active`, `runtime_policy_version`, and automated `cost_hints` (such as `raw_source_retained`, `segment_proxy_egress`, `expired_upload_backlog`, `staging_disk_pressure`).

### `GET /v1/admin/jobs`
- Query params: `?status=queued|running|completed|failed|cancelled&limit=1..=200` (default `50`).

### `POST /v1/admin/jobs/{id}/retry`
- Valid states for retry: **`failed` (`dead`), `cancelled`, OR unclaimed `queued`/`pending` jobs (`claimed_by IS NULL`)**.
- Activating retry resets attempts/errors, sets `next_run_at = now`, invalidates video caches, and immediately triggers `dispatch_bridge.notify_job_enqueued`.
- Actively leased **`running` jobs return `409 Conflict`** so concurrent workers are never hijacked.

### `POST /v1/admin/jobs/{id}/cancel`
- Cancels `queued` or `running` jobs, fires `CancellationRegistry` + `ClusterEvent::VideoCancelled`, and causes active worker heartbeats to abort cleanly.

### Split `api` Mode Dispatch Watchdog
When running `stream-server --mode api` with an external executor (`ecs_task`, `kubernetes_job`, `external_webhook`), a background watchdog scans every **30 seconds** for unclaimed `queued` jobs older than 30s and re-dispatches them automatically so dropped webhook/dispatch notifications self-heal.

---

## 3. Remote & Serverless Worker HTTP Protocol (`--mode worker-http`)

For serverless/stateless workers invoking `--mode worker-http`:
- `worker-http` exposes `POST /invoke` authenticated via HMAC-signed `SignedExecutionEnvelope` (`STREAM_MASTER_KEY` / `STREAM_DISPATCH_WEBHOOK_SECRET`), `GET /healthz`, `GET /healthz/live`, `GET /healthz/ready`, and `GET /metrics`.
- Remote workers report incremental progress and completion back to the Control Plane using scoped job Bearer tokens (`SignedJobClaims`):
  - `POST /v1/internal/workers/jobs/{job_id}/progress` `{ progress_pct, stage_detail }`
  - `POST /v1/internal/workers/jobs/{job_id}/complete` `{ ok, error_message, duration_secs, source_width, source_height, has_dash, poster_key, storyboard_vtt_key, renditions }`

---

## 4. Admin Web UI (`/admin/`)

Navigate to `http://<admin-host>/admin/` (dedicated `admin_listen_addr` recommended in production):
1. **Overview:** Cluster status badges (`auth`, `mode`, `db`, `storage`, `policy`), queue/video/upload KPIs, automated cost-optimization hints, recent activity, live ring logs.
2. **Access Control:** Switch live `auth.mode` (`disabled`, `api_key`, `jwt`, `oidc`), `allow_public_streams`, playback token TTL, mint and immediately revoke scoped RBAC API keys.
3. **Storage & CORS:** Add/edit/test global or tenant BYOS profiles (`r2`, `s3`, `gcs`, `azblob`), set `upload_mode`, `edge_delivery`, `signed_url_ttl_secs`, `delete_raw_after_ready`, switch default upload target, and run **CORS Playback Probe** to verify browser `OPTIONS` + `Range` playback before sending traffic.
4. **Compute & Pipeline:** Configure `DispatchPolicy` (ECS, EKS/K8s, Webhook, embedded, concurrency, staging guard), ABR ladder (`360p`–`2160p`), `remux_if_compatible`, `encryption_mode`, `encode_preset`, `ffmpeg_threads`, `segment_duration_secs`, `gop_size`, **Edge Delivery & ABR Player** (`direct_segment_uris`, `edge_signing_mode`, `signed_url_ttl_secs`, `cloudfront_prefix_bucket_secs`, 307 fallback, ABR bandwidth & buffer bounds), plus **Security & Retention** (`embed_frame_ancestors`, `csp_extra_media_origins`, `enable_hsts`, upload resumption window). Supports **Dry-Run Diff** before **Apply Policy** and preserves unexposed dispatch fields.
5. **Jobs & Queue:** Search & filter transcode jobs, monitor live stage progress, **Retry** failed/cancelled/unclaimed-queued jobs, or **Cancel** active jobs.
6. **Manifests, Audit & CLI:** Edit full redacted YAML manifest with live dry-run diff, roll back immutable revisions, export zero-secret deployment blueprints (`env`, `docker-compose`, `k8s-scaledjob`, `ecs-fargate`, `systemd`), and audit all control-plane actions.

---

## 5. Pre-Traffic & Real Production Traffic Test Plan

Execute these steps before and during your production load test:

### Step A: Pre-Flight Verification
1. Set `STREAM_MASTER_KEY` (>= 32 bytes), database URL (`postgres://...` recommended for multi-node), and `[security].hardened = true` with isolated `admin_listen_addr`.
2. Configure `[storage]` / `StorageProfile` (`delete_raw_after_ready = true`, `public_base_url`, `edge_delivery`, `signed_url_ttl_secs`).
3. Run `streamctl storage verify-playback <profile_id> --origin https://your-player-origin` (or Admin UI **CORS Probe**) and confirm `OPTIONS 200` + `Range 206` + `Access-Control-Allow-Origin` pass.
4. Check `streamctl get runtime-policy -o yaml` or Admin UI **Compute & Pipeline** to verify:
   - `abr_player.direct_segment_uris: true` (zero-hop CDN delivery)
   - `edge_delivery.edge_signing_mode`: `cloudfront_prefix` (for CloudFront CDN caching) or `cloudflare_hmac` / `presigned_get`
   - `edge_delivery.signed_url_ttl_secs`: short TTL (`60`–`300`)
   - `media_defaults.profiles`: desired ladder (e.g. `["360p","480p","720p","1080p"]`, add `"1440p"`/`"2160p"` if ingesting 4K)

### Step B: Functional Smoke (All Critical Flows)
1. **Ingest:** Test `POST /v1/videos` -> TUS `PATCH` / direct `presigned` / `multipart_presigned` + `/complete`. Verify webhook HMAC signature or `GET /v1/videos/{id}` reaches `ready`.
2. **Zero-Hop Playback:** Request `GET /streams/{id}/master.m3u8` and `GET /streams/{id}/v_720p/prog_index.m3u8`; verify segment URLs point directly to CDN/bucket with valid query signatures, `206 Partial Content` succeeds on range fetch, and `#EXT-X-KEY` (if `aes128`) stays at `/streams/{id}/encryption.key` with `Cache-Control: private, no-store`.
3. **Per-Video Encryption Safety:** Upload Video 1 under `aes128`, flip policy to `none`, upload Video 2, verify Video 1 `/encryption.key` still returns `200` and Video 2 returns `404`.
4. **Control Switch:** Toggle `direct_segment_uris: false` via `streamctl apply` / UI and confirm next `prog_index.m3u8` immediately switches to Control Plane relative URLs and segments enforce `307` redirects (`ManifestCache` invalidated automatically).

### Step C: Real Traffic & Stress Observation
Watch live telemetry while ramping concurrent uploads & playback sessions:
- Watch queue & latency: `streamctl jobs watch` and `GET /metrics` (`stream_http_requests_total`, `stream_cache_lookups_total`, `stream_manifest_singleflight_coalesced_total`, `stream_transcode_*`).
- Confirm zero API bottleneck on segment reads during playback (`307`/proxy counters near zero when `direct_segment_uris = true`, high CDN edge cache hit rate with `cloudfront_prefix`).
- Verify graceful delete & cleanup (`DELETE /v1/videos/{id}` cancels in-flight jobs and purges storage objects).
