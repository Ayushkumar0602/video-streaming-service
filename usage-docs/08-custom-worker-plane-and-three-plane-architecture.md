# 08 — 3-Plane Production Architecture & DB-less Custom Worker Protocol

This guide covers splitting deployment responsibilities into **Control Plane**, **Stream Delivery Plane**, and **Worker Plane**, and building or running custom workers with zero PostgreSQL or master-key exposure.

---

## 1. Why Three Separate Planes?

| Binary | Plane | Owns | Excludes |
| :--- | :--- | :--- | :--- |
| `stream-control-plane` | **Control Plane** | `/v1/videos*`, `/v1/uploads*`, `/v1/storage*`, `/v1/admin/*`, `/v1/audit/events`, `/v1/diagnostics/logs`, `/v1/internal/workers/*`, `/admin/`, Studio `/`, **DB migrations (`PG_MIGRATOR`)**, `MaintenanceCoordinator` (`deletion_jobs`, `webhook_outbox`, zombie lease reaper), `ComputeDispatchBridge`. | `/streams/*`, `/watch/*`, `/v1/videos/{id}/abr-config`, FFmpeg/Shaka media execution. |
| `stream-playback` | **Stream Plane** | `/streams/{id}/master.m3u8`, `/streams/{id}/manifest.mpd`, `/streams/{id}/encryption.key`, `/streams/{id}/{*path}`, `/v1/videos/{id}/abr-config`, `/watch/{id}`, `ReadyStatusCache`, `ManifestCache`, `PlaybackTokenSigner`, `EdgeUrlSigner`, `PostgresNotifyControlBus` sync. | Upload/CRUD, `/admin/*`, `/v1/internal/workers/*`, DB migrations, FFmpeg/worker crates. |
| `stream-worker` | **Worker Plane** | `MediaPipelineRunner`, sandboxed `ffprobe` / `ffmpeg` / `packager` (`-protocol_whitelist`, `-format_whitelist`, timeouts, output caps, `-pgid killpg`), `worker`, `worker-once`, `worker-http` modes. | HTTP upload/playback/admin routers, DB migrations, `HotReloadableAuthPolicy` initialization. |

*(For single-node development and Docker Compose quickstarts, `stream-server --mode all` composes all three planes into one process.)*

---

## 2. Running `stream-worker` DB-less & Secret-less (`HttpWorkerControlClient`)

When `--control-plane-url` (`STREAM_CONTROL_PLANE_URL`) is passed to `stream-worker`, workers connect **only to the Control Plane over HTTPS** — requiring **no `STREAM_DATABASE__URL`**, **no `STREAM_MASTER_KEY`**, and **no long-lived S3/R2 bucket keys**:

```bash
export STREAM_CONTROL_PLANE_URL="https://cp.internal"
export STREAM_WORKER_CONTROL_TOKEN="<32+-byte shared secret>"
export STREAM_WORKER__EXECUTOR_KIND="gpu-nvenc" # Optional label surfaced in /v1/admin/workers

# Long-running poller daemon
stream-worker --mode worker

# One-shot serverless container (ECS RunTask / K8s Job)
stream-worker --mode worker-once --claim-next

# Push-invoked serverless HTTP listener (POST /invoke)
stream-worker --mode worker-http
```

### Worker Auth Secret Rules (Strictly Enforced)
- Both `STREAM_WORKER_CONTROL_TOKEN` and `STREAM_DISPATCH_WEBHOOK_SECRET` require **`>= 32` bytes (`MIN_HMAC_SECRET_BYTES`)**.
- `[webhooks].secret` and `[auth].jwt_hs256_secret` are **explicitly excluded** from `/v1/internal/workers/*` authentication so webhook receivers and end-user JWT issuers can never authenticate as workers.
- All endpoints bound to a specific job carry the scoped HMAC-SHA256 Bearer token (`WorkerJobManifest.lease_token`, encoding `SignedJobClaims`: `{ job_id, video_id, tenant_id, worker_id, attempt, exp_unix }`). If Worker A's lease expires and Worker B claims attempt 2, stale calls from Worker A fail closed with **`409 Conflict`**.

---

## 3. Custom Developer / External Worker HTTP Contract

Any custom video processor (Python GPU pipeline, Go daemon, AWS MediaConvert bridge, Modal/Batch job) can act as a Worker Plane by speaking HTTPS to `/v1/internal/workers/*`:

| Endpoint | Auth Required | Purpose |
| :--- | :--- | :--- |
| `POST /v1/internal/workers/jobs/claim` | `ControlSecret` Bearer (`STREAM_WORKER_CONTROL_TOKEN` / `STREAM_DISPATCH_WEBHOOK_SECRET` / `STREAM_MASTER_KEY`) | Claims the next pending job (or specific optional `job_id`), transitions video to `processing` only after manifest/token/source prep succeeds, and returns `WorkerJobManifest` (`job_id`, `video_id`, `source_key`, `source_get_url`, `lease_token` — the scoped job Bearer token — plus `lease_secs`, `lease_expires_at`, `attempt`, `max_attempts`, `transcode` options, derived `encryption` key/IV if `aes128`, `callbacks` URLs; no separate `job_token` or `worker_id` field). |
| `POST /v1/internal/workers/jobs/{id}/heartbeat` | `lease_token` (`SignedJobClaims`) or `ControlSecret` | Renews SQL job lease + updates `worker_heartbeats` (`active_jobs`, `max_concurrent_jobs = 1` for `worker-once`, `executor_kind`, `free_staging_bytes`, `total_staging_bytes`). Returns `{ "status": "continue" | "cancel", "lease_expires_at": "..." }`. Abort work immediately on `"cancel"`. |
| `POST /v1/internal/workers/jobs/{id}/presign-uploads` | `lease_token` or `ControlSecret` | Validates full canonical storage keys prefixed with `videos/{video_id}/` (rejects `..`, traversal, or unprefixed relative paths with `400`) and returns `PresignedUploadTarget` `PUT` URLs directly to S3/R2/GCS/AzBlob — or scoped `/v1/internal/workers/jobs/{id}/object/{*key}` URLs when using `LocalFS`. |
| `POST /v1/internal/workers/jobs/{id}/presign-downloads` | `lease_token` or `ControlSecret` | Validates intermediate keys strictly under `videos/{video_id}/tmp_chunks/` (`chunk_XXXX.mkv` chunks, extracted `audio.m4a`, chunk `out_XXXX/` segments — keys outside `tmp_chunks/` such as thumbnails/poster are rejected with `403`) and returns presigned `GET` URLs (or scoped `/v1/internal/workers/jobs/{id}/object/{*key}` fallback URLs). |
| `GET /v1/internal/workers/jobs/{id}/source` | Scoped `lease_token` only | Fallback streaming source download when storage backend has no `presign_get`. |
| `PUT /v1/internal/workers/jobs/{id}/object/{*key}` | Scoped `lease_token` only | Fallback streaming artifact upload scoped strictly to `videos/{video_id}/`. |
| `POST /v1/internal/workers/jobs/{id}/fanout` | `lease_token` or `ControlSecret` | Persists `parent_meta` and atomically fans out GOP-split `chunk` child jobs (`split -> parallel chunk -> stitch` DAG), notifying configured dispatchers. |
| `POST /v1/internal/workers/jobs/{id}/chunk-complete` | `lease_token` or `ControlSecret` | Completes a single `chunk` sub-job (`chunk_index` + uploaded `tracks`) and transitions the parent `stitch` job to `queued` once all chunks finish. |
| `GET /v1/internal/workers/jobs/{id}/status` | `lease_token` or `ControlSecret` | Lightweight cancellation/readiness check returning `{ state: "active" \| "cancelled" \| "already_ready" }`. |
| `POST /v1/internal/workers/jobs/{id}/progress` | `lease_token` or `ControlSecret` | Updates `{ progress_pct, stage_detail }` for Admin/Studio UI polling. |
| `POST /v1/internal/workers/jobs/{id}/stage-timing` | `lease_token` or `ControlSecret` | Records `{ stage, elapsed_ms }` telemetry. |
| `POST /v1/internal/workers/jobs/{id}/complete` | `lease_token` or `ControlSecret` | Idempotently persists `renditions`, media metadata, `encryption_mode`, `storyboard_vtt_key`, `poster_key`, transitions video to `ready` + enqueues `video.ready` webhook outbox, completes `transcode_jobs` lease, cleans raw source if `delete_raw_after_ready`, invalidates playback caches, and decrements worker `active_jobs`. |
| `POST /v1/internal/workers/jobs/{id}/fail` | `lease_token` or `ControlSecret` | Records failure (retries with backoff or transitions exhausted attempts to `dead` / `video.failed` outbox); returns `409 Conflict` if lease was already lost. |
| `POST /v1/internal/workers/jobs/{id}/release` | `lease_token` or `ControlSecret` | Voluntarily releases lease back to `queued`/`pending` after `defer_after_secs`. |
| `POST /v1/internal/workers/jobs/{id}/cleanup` | `lease_token` or `ControlSecret` | Cleans partial/staging artifacts on cancellation or retry. |

---

## 4. High-Performance Media Pipeline (Zero-Copy GPU, Distributed GOP DAG & Direct fMP4)

- **Runtime GPU Probe & Zero-Copy Scaling (`stream-media`):** On startup/claim, workers probe `ffmpeg -encoders` and run bounded hardware capability checks (`probe_encoder_usable_with_cancel`, `probe_hw_scale_support_with_cancel`):
  - **NVIDIA CUDA/NVENC:** Decodes on GPU and scales via `scale_cuda` zero-copy filtergraphs (`h264_nvenc` with `p1..=p7` presets mapped internally by `stream-media` from `ultrafast`..`veryslow`; config and manifest validation rejects raw `p1..p7` strings).
  - **Intel QSV:** Hardware decode + `scale_qsv` (`h264_qsv`).
  - **Linux VAAPI:** Hardware decode + `scale_vaapi` (`h264_vaapi` via `VAAPI_DEVICE`).
  - **macOS VideoToolbox & Fallback:** `h264_videotoolbox` or automatic fallback to CPU `libx264` when a hardware probe fails.
- **Distributed GOP Chunk DAG (`distributed_chunking = true`):** Long videos (`>= distributed_split_min_secs`, default `300s`) split cleanly at GOP keyframes (`split` -> `POST /fanout` -> parallel `chunk` jobs across multiple workers -> `POST /chunk-complete` -> `stitch` direct CMAF fMP4 concat + packaging -> `POST /complete`).
- **Direct fMP4 CMAF Packaging:** Uses `frag_keyframe+empty_moov+default_base_moof` direct CMAF concat (`build_direct_cmaf_concat_args`) without redundant `-movflags +faststart` full-file rewrites.

---

## 5. Cloud-Native Dispatch & Queue Adapters

- **AWS ECS (`ecs_task`):** Automatically resolves SigV4 credentials through the native chain (`static env` → `ECS Task Role AWS_CONTAINER_CREDENTIALS_*` → `EKS IRSA AWS_WEB_IDENTITY_TOKEN_FILE` → `EC2 IMDSv2`) with `X-Amz-Security-Token` pre-expiry refresh and **fails closed** before sending any unsigned `RunTask` HTTP request.
- **Kubernetes (`kubernetes_job` / `eks`):** Uses `STREAM_K8S_BEARER_TOKEN` or dynamically watches `/var/run/secrets/kubernetes.io/serviceaccount/token` + `ca.crt` so rotated projected ServiceAccount tokens stay valid automatically.
- **Queue Wakeups (`[queue]`):** Defaults to durable PostgreSQL/SQLite polling + `LISTEN job_enqueued`, with optional `redis_streams` (TLS `rediss://`, `AUTH`, `XGROUP`/`XREADGROUP`/`XACK`) and `http_bridge` (`publish`/`receive`/`ack` webhooks) wakeups fenced by SQL CAS leases.
