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

### Operational Admin Endpoints (`/v1/admin/*`)
| Endpoint | Method | Purpose |
| :--- | :--- | :--- |
| `/v1/admin/overview` | `GET` | Cluster queue depths (`queued`, `running`, `failed`, `completed`, `cancelled`, `active_leases`, `oldest_queued_age_secs`), active/expired upload counts, video counts, worker-aggregated staging telemetry (`staging_pressure_active`), `runtime_policy_version`, and `cost_hints` (`raw_source_retained`, `segment_proxy_egress`, `expired_upload_backlog`, `staging_disk_pressure`). |
| `/v1/admin/jobs` | `GET` | Lists transcode jobs (`?status=queued\|running\|completed\|failed\|cancelled&limit=1..=200`, default `50`). |
| `/v1/admin/jobs/{id}/retry` | `POST` | Retries **`failed` (`dead`), `cancelled`, or unclaimed `queued`/`pending`** jobs (`409 Conflict` if actively leased `running`, or if a `split` job is already `completed`); triggers `dispatch_bridge.notify_job_enqueued`. *(Note: if a distributed `stitch` job dead-letters and `tmp_chunks/` has been purged, retrying the `stitch` job fails because intermediates are gone.)* |
| `/v1/admin/jobs/{id}/cancel` | `POST` | Cancels `queued` or `running` jobs, fires `CancellationRegistry` + `ClusterEvent::VideoCancelled`, and aborts active worker heartbeats. |
| `/v1/admin/uploads` | `GET` | Lists active, stalled, expired, or completed upload sessions (`?status=&limit=1..=200`). |
| `/v1/admin/uploads/{id}/abort` | `POST` | Aborts an active/stalled upload, aborts multipart/staged parts in object storage, enqueues cleanup deletion, and tombstones the asset. |
| `/v1/admin/videos` | `GET` | Lists operational video catalog rows with parsed `stage_timings_json` (`?status=&limit=1..=200`). |
| `/v1/admin/videos/{id}/timeline` | `GET` | Returns video metadata, parsed `stage_timings`, associated jobs, and cluster-wide DB `execution_logs`. |
| `/v1/admin/workers` | `GET` | Lists active and stale workers with `hwaccel`, `encoder`, `supports_hw_scale`, `executor_kind`, `active_jobs`/`max_concurrent_jobs`, and staging disk bytes (`?limit=1..=200`). |
| `/v1/admin/deletions` | `GET` | Lists async `deletion_jobs` and `dead_letter` purge failures (`?status=&limit=1..=200`). |
| `/v1/admin/deletions/{id}/retry` | `POST` | Re-queues a `failed` or `dead_letter` deletion job to `pending`. |
| `/v1/admin/webhooks/outbox` | `GET` | Lists `webhook_outbox` deliveries, pending retries, and dead-letter entries (`?status=&limit=1..=200`). |
| `/v1/admin/webhooks/outbox/{id}/replay` | `POST` | Re-queues a `dead_letter` or `delivered` webhook outbox entry for delivery. |
| `/v1/admin/quotas` | `GET` | Lists configured per-tenant and `"*"` wildcard quota policies with live usage summaries. |
| `/v1/admin/quotas/{tenant_id}` | `GET` / `PUT` / `DELETE` | Inspects (`policy` + `effective_policy` + `usage`), upserts, or removes a tenant quota override. |

### Split Maintenance, DB Startup & Dispatch Watchdog
Both Control Plane and persistent Worker nodes run the leader-elected `MaintenanceCoordinator` (`maintenance_leases`, `15s` deletion/outbox/zombie sweeps); whenever `run_zombie_lease_sweep` reclaims an expired lease back to `queued`, it immediately notifies any configured `JobDispatcherPort` (`ecs_task`, `kubernetes_job`, `external_webhook`) alongside `stream-control-plane`'s 30s unclaimed job watchdog.

> **Startup Database Connectivity Warning (`stream-control-plane` & `stream-playback`):** Both binaries exit with an error if the initial PostgreSQL connection pool cannot be acquired across startup retries (`acquire_timeout_secs`, default `5s` + `connect_retry_max_wait_secs`). In multi-AZ or cross-region VPC peering deployments, ensure security groups and peering routes exist before launching tasks, or increase `STREAM_DATABASE__ACQUIRE_TIMEOUT_SECS` (e.g. `15`).

### Concrete Operational `curl` Examples
```bash
# Cluster overview & live worker capacity
curl -fsS -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" https://api.example.com/v1/admin/overview | jq
curl -fsS -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" https://api.example.com/v1/admin/workers | jq

# Inspect failed/queued jobs and retry a dead job
curl -fsS -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" "https://api.example.com/v1/admin/jobs?status=failed&limit=20" | jq
curl -fsS -X POST -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" "https://api.example.com/v1/admin/jobs/${JOB_ID}/retry" | jq
```

---

## 3. Remote Worker Control API & `worker-http` (`stream-worker`)

Both `stream-worker` (when `STREAM_CONTROL_PLANE_URL` is configured) and custom external workers coordinate over HTTPS `/v1/internal/workers/*` (`STREAM_WORKER_CONTROL_TOKEN` / `STREAM_DISPATCH_WEBHOOK_SECRET`, `>= 32` bytes, strictly isolated from `webhooks.secret` and `jwt_hs256_secret`):
- **Job lifecycle:** `/v1/internal/workers/jobs/claim` -> `/heartbeat` (returns `{ status: "continue" | "cancel" }` and refreshes `worker_heartbeats`) -> `/presign-uploads` (or scoped `/source` & `/object/{*key}`) -> `/progress` -> `/complete` (fenced by `(worker_id, attempt)` `409 Conflict` check, completes `transcode_jobs`, fires `video.ready` webhook outbox, and decrements `active_jobs` via `saturating_sub(1)`) / `/fail` / `/release`.
- **Serverless Push (`--mode worker-http`):** Exposes `POST /invoke` authenticated via HMAC-signed `SignedExecutionEnvelope`, plus `/healthz`, `/healthz/live`, `/healthz/ready`, and `/metrics`.
- **`worker-once` Slots & Telemetry:** One-shot containers report `max_concurrent_jobs = 1` and refresh `worker_heartbeats.last_heartbeat_at` continuously on every lease heartbeat tick (`overview` aggregates active worker `free_staging_bytes` in `api` mode).

See [08 — 3-Plane Architecture & DB-less Custom Worker Protocol](./08-custom-worker-plane-and-three-plane-architecture.md) for full request/response contracts.

---

## 4. Admin Web UI (`/admin/`) & Studio UI (`/`)

### Admin Web UI (`/admin/`)
Navigate to `http://<admin-host>/admin/` (dedicated `admin_listen_addr` recommended in production):
1. **Overview:** Cluster status badges (`auth`, `mode`, `db`, `storage`, `policy`), queue/video/upload KPIs, **aggregated multi-worker staging telemetry** (`API split mode` aware), automated cost-optimization hints, recent activity, live ring logs.
2. **Access Control:** Switch live `auth.mode` (`disabled`, `api_key`, `jwt`, `oidc`), `allow_public_streams`, playback token TTL, mint/revoke scoped RBAC API keys, and manage **Tenant Quotas** (`*` wildcard global default + per-tenant storage/upload/job/duration/pixel ceilings with live usage).
3. **Storage & CORS:** Add/edit/test global or tenant BYOS profiles (`r2`, `s3`, `gcs`, `azblob`), set `upload_mode`, `edge_delivery`, `signed_url_ttl_secs`, `delete_raw_after_ready`, switch default upload target, and run **CORS Playback Probe** to verify browser `OPTIONS` + `Range` playback before sending traffic.
4. **Compute & Pipeline:** Configure `DispatchPolicy` (ECS, EKS/K8s, Webhook, embedded, concurrency, staging guard), ABR ladder (`360p`–`2160p`), `remux_if_compatible`, `encryption_mode`, `encode_preset`, `ffmpeg_threads`, `max_fps`, `segment_duration_secs`, `gop_size`, `distributed_chunking` / `distributed_split_min_secs`, **Edge Delivery & ABR Player** (`direct_segment_uris`, `edge_signing_mode`, `signed_url_ttl_secs`, `cloudfront_prefix_bucket_secs`, 307 fallback, ABR bandwidth & buffer bounds), plus **Security & Retention** (`embed_frame_ancestors`, `csp_extra_media_origins`, `enable_hsts`, upload resumption window). Supports **Dry-Run Diff** before **Apply Policy** and preserves unexposed dispatch fields.
5. **Workers, Jobs & Uploads:** Inspect live **Workers** with GPU/CPU + `+hw-scale` acceleration badges (`GPU · nvenc / h264_nvenc (+hw-scale)` vs `CPU · libx264 (fallback)`), ephemeral `worker-once` `1/1` vs pool `active/cap` slot bars, and staging disk gauges; monitor/abort active uploads; retry/cancel transcode jobs.
6. **Manifests, Diagnostics & Audit:** Edit full redacted YAML manifest with live dry-run diff, roll back immutable revisions, export zero-secret deployment blueprints (`env`, `docker-compose`, `k8s-scaledjob`, `ecs-fargate`, `systemd`, `three-plane-ecs`, `three-plane-eks`, `three-plane-compose`, `external-custom-worker`), manage deletions/webhook outbox replays, and view the **Cluster DB `execution_logs` vs. Single-Pod ALB HTTP Ring-Buffer Scope Banner** in Diagnostics.

### Studio UI (`/`) JWT Expiry Countdown Banner
When callers authenticate to the Studio UI (`/`) with a Bearer **JWT** carrying an `exp` claim, the header displays a live `JWT: MM:SS` countdown pill and raises a dismissible warning banner when nearing expiry (turning into a non-dismissible `Re-authenticate` expired banner once `exp` passes) so operators do not start long uploads with an expiring token. Query playback tokens are redacted before URL rendering/diagnostics export, and rapid video switching cancels stale manifest/HLS/DASH attachments.

> **Admin UI Sign-Out & Fail-Closed RBAC:** Admin UI (`/admin/`) gates controls strictly on `whoami.permissions.* === true`, discards out-of-order background polling/drawer responses, and clears cached state + closes open modals (`reveal-key-modal`, timeline drawer, confirm dialogs) immediately upon sign-out or `401 Unauthorized`.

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
- **Measure real empirical transcode & CMAF throughput before sizing production capacity:**
  ```bash
  # Dry-run schema + host hardware check:
  python3 scripts/benchmark_transcode.py --mode dry-run
  # Local synthetic ffmpeg + direct fMP4 CMAF benchmark:
  python3 scripts/benchmark_transcode.py --mode local --duration-secs 30 --encoder cpu --preset veryfast
  # End-to-end API upload + transcode benchmark against a running Control Plane:
  python3 scripts/benchmark_transcode.py --mode api --api-url http://127.0.0.1:8080 --duration-secs 30
  ```
