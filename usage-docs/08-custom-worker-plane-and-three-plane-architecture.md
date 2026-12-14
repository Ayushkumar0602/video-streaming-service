# 08 — 3-Plane Production Architecture & DB-less Custom Worker Protocol

This guide covers splitting deployment responsibilities into **Control Plane**, **Stream Delivery Plane**, and **Worker Plane**, configuring ingress routing across planes, and building compliant DB-less custom workers against `/v1/internal/workers/jobs/*` with exact `serde` wire schemas and end-to-end examples.

---

## 1. Three-Plane Responsibilities & Ingress Routing

| Binary | Plane | Owns | Excludes |
| :--- | :--- | :--- | :--- |
| `stream-control-plane` | **Control Plane** | `/v1/videos*`, `/v1/uploads*`, `/v1/storage*`, `/v1/admin/*`, `/v1/audit/events`, `/v1/diagnostics/logs`, `/v1/internal/workers/*`, `/admin/`, Studio `/`, **DB migrations (`PG_MIGRATOR`)**, `MaintenanceCoordinator`, `ComputeDispatchBridge`. | `/streams/*` (including `/streams/{id}/encryption.key`), `/watch/*`, `/v1/videos/{id}/abr-config`, FFmpeg/Shaka media execution. |
| `stream-playback` | **Stream Plane** | `/streams/{id}/master.m3u8`, `/streams/{id}/manifest.mpd`, `/streams/{id}/encryption.key`, `/streams/{id}/{*path}`, `/v1/videos/{id}/abr-config`, `/watch/{id}`, `/v1/videos/{id}/playback-session`, `ReadyStatusCache`, `ManifestCache`, `PlaybackTokenSigner`, `EdgeUrlSigner`, `PostgresNotifyControlBus` sync. | Upload/CRUD, `/admin/*`, `/v1/internal/workers/*`, DB migrations, FFmpeg/worker crates. |
| `stream-worker` | **Worker Plane** | `MediaPipelineRunner`, sandboxed `ffprobe` / `ffmpeg` / `packager` (`-protocol_whitelist`, `-format_whitelist`, timeouts, output caps, `-pgid killpg`), `worker`, `worker-once`, `worker-http` modes. | HTTP upload/playback/admin routers, DB migrations, `HotReloadableAuthPolicy` initialization. |

*(For single-node development and Docker Compose quickstarts, `stream-server --mode all` composes all three planes into one process.)*

> **Mandatory Reverse Proxy / ALB Rules for Studio `/`:** Because Studio (`/`) calls relative `/streams/{id}/master.m3u8` on its own host while `stream-control-plane` excludes all `/streams/*` routes, your public ALB / Nginx / Gateway must route:
> - `/streams/*` (including `/streams/*/encryption.key`), `/watch/*`, `/v1/videos/*/abr-config` -> `stream-playback` (with `STREAM_MASTER_KEY` / `[kms]` identical to `stream-control-plane`)
> - All other routes (`/v1/*`, `/admin/*`, `/`) -> `stream-control-plane`

---

## 2. Running `stream-worker` DB-less & Secret-less (`HttpWorkerControlClient`)

When `--control-plane-url` (`STREAM_CONTROL_PLANE_URL`) is passed to `stream-worker`, workers connect **only to the Control Plane over HTTPS** — requiring **no `STREAM_DATABASE__URL`**, **no `STREAM_MASTER_KEY`**, and **no long-lived S3/R2 bucket keys**:

```bash
export STREAM_CONTROL_PLANE_URL="https://cp.internal"
export STREAM_WORKER_CONTROL_TOKEN="<32+-byte shared secret>"
export STREAM_WORKER__EXECUTOR_KIND="gpu-nvenc" # Optional label surfaced in /v1/admin/workers
export STREAM_TRANSCODER__MAX_CONCURRENT_JOBS="2"

# Long-running poller daemon
stream-worker --mode worker

# One-shot serverless container (ECS RunTask / K8s Job)
stream-worker --mode worker-once --claim-next

# Push-invoked serverless HTTP listener (POST /invoke)
stream-worker --mode worker-http
```

> **Container Entrypoint Warning:** The official `worker` Docker image already sets `ENTRYPOINT ["stream-worker"]`. In ECS/Kubernetes task definitions, pass **only CLI flags** (`["--mode", "worker"]`), never repeat `"stream-worker"`.

### Worker Auth Secret & Lease Rules (Strictly Enforced)
- Both `STREAM_WORKER_CONTROL_TOKEN` and `STREAM_DISPATCH_WEBHOOK_SECRET` require **`>= 32` bytes (`MIN_HMAC_SECRET_BYTES`)**.
- `[webhooks].secret` and `[auth].jwt_hs256_secret` are **explicitly excluded** from `/v1/internal/workers/*` authentication.
- Job-scoped endpoints accept `WorkerJobManifest.lease_token` (`SignedJobClaims`: `{ job_id, video_id, tenant_id, worker_id, attempt, exp_unix }`). If Worker A's lease expires and Worker B claims attempt 2, stale calls from Worker A fail closed with **`409 Conflict`**.

---

## 3. Exact HTTP Contract for Custom / External Workers (`/v1/internal/workers/*`)

> **Critical Lease & Schema Warnings for Implementers:**
> 1. **ALWAYS send `lease_secs` AND `worker_id` in `POST /heartbeat`!** In Rust, `WorkerHeartbeatRequest` defaults omitted `lease_secs` to `0`, which the server clamps to `MIN_WORKER_LEASE_SECS = 5` seconds (`clamp(5, 3600)`). **Omitting `lease_secs` on heartbeat actively shrinks a 60s claim lease down to 5 seconds**, causing `MaintenanceCoordinator` to zombie-reap healthy jobs mid-encode! Always pass `"lease_secs": 60` (or `120`) and poll every `lease_secs / 3`.
> 2. **Check Exact `serde` Shapes Below:** `transcode.profiles` in `/claim` is an array of **full profile objects** (not strings); `/presign-uploads` and `/presign-downloads` return `{ "targets": [{ "key", "put_url"|"get_url", "headers" }] }`; `/fanout` requires `chunks[i].chunk_meta_json` as a **serialized JSON string**; and `/complete` `renditions[i]` strictly requires `id`, `video_id`, `created_at`, and `codec: "h264" | "av1"` (MIME strings like `"avc1.640028"` fail with `422`!).

### Endpoints Overview

| Endpoint | Method | Auth Header | Purpose |
| :--- | :--- | :--- | :--- |
| `/v1/internal/workers/jobs/claim` | `POST` | `Authorization: Bearer <ControlSecret>` | Claims next pending job (or optional `job_id`), transitions video to `processing`, returns `WorkerJobManifest` (`200`, or `204 No Content` when empty). |
| `/v1/internal/workers/jobs/{job_id}/heartbeat` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Renews lease TTL (`lease_secs`, `5..=3600`) and updates `worker_heartbeats`; returns `{ status: "continue" | "cancel", lease_expires_at }`. |
| `/v1/internal/workers/jobs/{job_id}/presign-uploads` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Signs `PUT` URLs (`1..=5000` keys) strictly under `videos/{video_id}/`. |
| `/v1/internal/workers/jobs/{job_id}/presign-downloads` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Signs `GET` URLs (`1..=5000` keys) strictly under `videos/{video_id}/tmp_chunks/`. |
| `/v1/internal/workers/jobs/{job_id}/source` | `GET` | Scoped `lease_token` only | Fallback streaming source download when storage has no `presign_get`. |
| `/v1/internal/workers/jobs/{job_id}/object/{*key}` | `GET` / `PUT` | Scoped `lease_token` only | Fallback streaming artifact transfer under `videos/{video_id}/` (`PUT` enforces `[server].max_upload_bytes` -> `413 Payload Too Large`). |
| `/v1/internal/workers/jobs/{job_id}/fanout` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Atomically persists `parent_meta` and enqueues `chunk` child jobs (`split` job only). |
| `/v1/internal/workers/jobs/{job_id}/chunk-complete` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Marks one `chunk` job done and enqueues `stitch` when all chunks finish. |
| `/v1/internal/workers/jobs/{job_id}/progress` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Updates `{ worker_id, attempt, progress_pct, stage_detail, stage_timing_ms }` (`attempt` required on `ControlSecret`). |
| `/v1/internal/workers/jobs/{job_id}/stage-timing` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Records `{ worker_id, attempt, stage, elapsed_ms }` telemetry. |
| `/v1/internal/workers/jobs/{job_id}/status` | `GET` | `Bearer <lease_token>` or `ControlSecret` | Returns `{ "state": "active" | "cancelled" | "already_ready" }`. |
| `/v1/internal/workers/jobs/{job_id}/complete` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Finalizes `ready` state, persists `renditions`, invalidates caches, deletes raw source if `delete_raw_after_ready`. |
| `/v1/internal/workers/jobs/{job_id}/fail` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Records failure (retried up to `max_attempts`, then `dead` + `video.failed` webhook). |
| `/v1/internal/workers/jobs/{job_id}/release` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Releases lease cleanly back to `queued` after `defer_after_secs`. |
| `/v1/internal/workers/jobs/{job_id}/cleanup` | `POST` | `Bearer <lease_token>` or `ControlSecret` | Triggers partial/staging cleanup on cancel (`{ cmaf_only, cancel, reason, worker_id }`). |

---

### Exact Request / Response JSON Payloads

#### 1. `POST /v1/internal/workers/jobs/claim`
Request:
```json
{
  "worker_id": "py-worker-01",
  "hostname": "ip-10-10-10-42",
  "worker_mode": "worker",
  "executor_kind": "custom-gpu",
  "accel": "nvenc",
  "max_concurrent_jobs": 2,
  "free_staging_bytes": 21474836480,
  "total_staging_bytes": 32212254720,
  "supports_ffmpeg": true,
  "supports_shaka": true,
  "encoder": "h264_nvenc",
  "job_id": null,
  "lease_secs": 120
}
```
Response (`200 OK`, or `204 No Content` if queue is empty):
```json
{
  "job_id": "01a25be1-1111-7000-8000-000000000001",
  "video_id": "01a25be0-206e-764b-add1-f1b1e9fa8d69",
  "tenant_id": "acme-prod",
  "storage_location": "s3",
  "source_key": "videos/01a25be0-206e-764b-add1-f1b1e9fa8d69/raw/source.mp4",
  "source_ext": "mp4",
  "source_get_url": "https://s3.us-east-1.amazonaws.com/...",
  "source_size_bytes": 81067515,
  "attempt": 1,
  "max_attempts": 3,
  "lease_token": "eyJqb2JfaWQiOi...",
  "lease_expires_at": "2026-12-10T00:02:00Z",
  "lease_secs": 120,
  "delete_raw_after_ready": true,
  "job_kind": "full",
  "parent_job_id": null,
  "chunk_index": null,
  "chunk_meta": null,
  "max_video_duration_secs": null,
  "max_source_pixels": null,
  "transcode": {
    "profiles": [
      {
        "name": "360p",
        "max_width": 640,
        "max_height": 360,
        "crf": 24,
        "maxrate_kbps": 800,
        "bufsize_kbps": 1600,
        "audio_kbps": 128,
        "codec": "h264"
      },
      {
        "name": "720p",
        "max_width": 1280,
        "max_height": 720,
        "crf": 22,
        "maxrate_kbps": 2800,
        "bufsize_kbps": 5600,
        "audio_kbps": 128,
        "codec": "h264"
      }
    ],
    "remux_if_compatible": false,
    "encode_preset": "veryfast",
    "ffmpeg_threads": 0,
    "max_fps": null,
    "segment_duration_secs": 4,
    "gop_size": 96,
    "keyframe_interval_secs": 2,
    "packaging_layout": "single_file",
    "manifest_mode": "vod",
    "packager": "auto",
    "chunk_split_min_duration_secs": 0,
    "chunk_segment_secs": 20,
    "chunk_max_parallel": 2,
    "distributed_chunking": false,
    "distributed_split_min_secs": 300,
    "probe_timeout_secs": 60,
    "transcode_timeout_secs": 7200
  },
  "encryption": {
    "mode": "none",
    "key_b64": null,
    "key_hex": null,
    "iv_hex": null,
    "key_uri": null,
    "key_id": null
  },
  "callbacks": {
    "heartbeat_url": "/v1/internal/workers/jobs/01a25be1-.../heartbeat",
    "presign_uploads_url": "/v1/internal/workers/jobs/01a25be1-.../presign-uploads",
    "presign_downloads_url": "/v1/internal/workers/jobs/01a25be1-.../presign-downloads",
    "fanout_url": "/v1/internal/workers/jobs/01a25be1-.../fanout",
    "chunk_complete_url": "/v1/internal/workers/jobs/01a25be1-.../chunk-complete",
    "progress_url": "/v1/internal/workers/jobs/01a25be1-.../progress",
    "complete_url": "/v1/internal/workers/jobs/01a25be1-.../complete",
    "fail_url": "/v1/internal/workers/jobs/01a25be1-.../fail"
  }
}
```

#### 2. `POST /v1/internal/workers/jobs/{job_id}/heartbeat`
Request (`worker_id` and `lease_secs` MUST be supplied — omitting `lease_secs` drops lease TTL to `5s`!):
```json
{
  "worker_id": "py-worker-01",
  "hostname": "ip-10-10-10-42",
  "worker_mode": "worker",
  "executor_kind": "custom-gpu",
  "accel": "nvenc",
  "active_jobs": 1,
  "max_concurrent_jobs": 2,
  "free_staging_bytes": 20401094656,
  "total_staging_bytes": 32212254720,
  "lease_secs": 120,
  "lease_token": "eyJqb2JfaWQiOi..."
}
```
Response (`200 OK` — abort immediately if `"status": "cancel"`):
```json
{
  "status": "continue",
  "lease_expires_at": "2026-12-10T00:04:00Z"
}
```

#### 3. `POST /v1/internal/workers/jobs/{job_id}/presign-uploads` & `.../presign-downloads`
Request (`1..=5000` keys):
```json
{
  "keys": [
    "videos/01a25be0-206e-764b-add1-f1b1e9fa8d69/cmaf/master.m3u8",
    "videos/01a25be0-206e-764b-add1-f1b1e9fa8d69/cmaf/v_720p/media.mp4"
  ],
  "worker_id": "py-worker-01",
  "attempt": 1
}
```
Response (`presign-uploads` returns **`put_url`**; `presign-downloads` returns **`get_url`**):
```json
{
  "targets": [
    {
      "key": "videos/01a25be0-206e-764b-add1-f1b1e9fa8d69/cmaf/master.m3u8",
      "put_url": "https://s3.us-east-1.amazonaws.com/...",
      "headers": {}
    },
    {
      "key": "videos/01a25be0-206e-764b-add1-f1b1e9fa8d69/cmaf/v_720p/media.mp4",
      "put_url": "https://s3.us-east-1.amazonaws.com/...",
      "headers": {}
    }
  ]
}
```
*(In `presign-downloads`, keys must strictly start with `videos/{video_id}/tmp_chunks/`; keys outside `tmp_chunks/` such as thumbnails/posters fail with `403 Forbidden`. Response field is `get_url`.)*

#### 4. `POST /v1/internal/workers/jobs/{job_id}/progress` & `.../stage-timing`
```json
POST /v1/internal/workers/jobs/{job_id}/progress
{ "progress_pct": 55, "stage_detail": "transcoding_720p", "stage_timing_ms": 12400 }

POST /v1/internal/workers/jobs/{job_id}/stage-timing
{ "stage": "ffmpeg_transcode", "elapsed_ms": 48200 }
```

#### 5. Distributed GOP Chunk DAG (`split` -> `/fanout` -> `chunk` -> `/chunk-complete` -> `stitch`)
- **Step 5a (`split` job calls `POST /fanout`):** Note that `chunks[i].chunk_meta_json` **must be a JSON-encoded string** (`json.dumps(...)`), NOT a nested JSON object (`422` otherwise):
```json
{
  "parent_meta": {
    "total_chunks": 2,
    "audio_key": "videos/01a25be0-.../tmp_chunks/audio.m4a",
    "poster_key": "videos/01a25be0-.../thumbnails/poster.jpg",
    "storyboard_sprite_key": "videos/01a25be0-.../thumbnails/sprite.jpg",
    "storyboard_vtt_key": "videos/01a25be0-.../thumbnails/storyboard.vtt",
    "duration_secs": 620.5,
    "source_width": 1920,
    "source_height": 1080,
    "target_fps": 30,
    "include_audio": true,
    "profiles": [],
    "stage_timings_ms": { "split": 4100 }
  },
  "chunks": [
    {
      "chunk_index": 0,
      "chunk_source_key": "videos/01a25be0-.../tmp_chunks/chunk_0000.mkv",
      "chunk_meta_json": "{\"chunk_index\":0,\"total_chunks\":2,\"chunk_source_key\":\"videos/01a25be0-.../tmp_chunks/chunk_0000.mkv\",\"include_audio\":false}"
    },
    {
      "chunk_index": 1,
      "chunk_source_key": "videos/01a25be0-.../tmp_chunks/chunk_0001.mkv",
      "chunk_meta_json": "{\"chunk_index\":1,\"total_chunks\":2,\"chunk_source_key\":\"videos/01a25be0-.../tmp_chunks/chunk_0001.mkv\",\"include_audio\":false}"
    }
  ],
  "worker_id": "py-worker-01",
  "attempt": 1
}
```
- **Step 5b (`chunk` worker calls `POST /chunk-complete`):** Each `tracks[]` item uses `ChunkOutputTrack` (`profile_name`, `object_key` under `tmp_chunks/`, `width`, `height`, `bitrate_kbps`, optional `fps`):
```json
{
  "chunk_index": 0,
  "tracks": [
    {
      "profile_name": "720p",
      "object_key": "videos/01a25be0-.../tmp_chunks/out_0000/v_720p.mp4",
      "width": 1280,
      "height": 720,
      "bitrate_kbps": 2800,
      "fps": 30
    }
  ],
  "stage_timings_ms": { "encode_chunk_0": 9200 },
  "worker_id": "py-worker-02",
  "attempt": 1
}
```
- **Step 5c (`stitch` worker claims `job_kind == "stitch"`):** The claimed `WorkerJobManifest` populates `manifest.chunk_meta` (`DistributedChunkMeta`) with `total_chunks`, `audio_key`, `poster_key`, `storyboard_*`, `duration_secs`, `source_width`, `source_height`, and `completed_chunks: [{ chunk_index, tracks, stage_timings_ms }]`. After packaging final CMAF outputs to `videos/{id}/cmaf/*` via `/presign-uploads`, `stitch` calls `POST /complete`.

#### 6. `POST /v1/internal/workers/jobs/{job_id}/complete`
Every object in `renditions` **must** match the exact `Rendition` struct (`id`, `video_id`, `profile_name`, `codec: "h264" | "av1"`, `audio_codec: "aac" | null`, `width`, `height`, `bitrate_kbps`, `audio_kbps`, `playlist_key`, `size_bytes`, `created_at` RFC3339):
```json
{
  "ok": true,
  "duration_secs": 32.8,
  "source_width": 1920,
  "source_height": 1080,
  "has_dash": true,
  "poster_key": "videos/01a25be0-206e-764b-add1-f1b1e9fa8d69/thumbnails/poster.jpg",
  "storyboard_vtt_key": "videos/01a25be0-206e-764b-add1-f1b1e9fa8d69/thumbnails/storyboard.vtt",
  "encryption_mode": "none",
  "renditions": [
    {
      "id": "01a25bf1-0e43-7490-84e1-c6aa1bf7ca98",
      "video_id": "01a25be0-206e-764b-add1-f1b1e9fa8d69",
      "profile_name": "720p",
      "codec": "h264",
      "audio_codec": "aac",
      "width": 1280,
      "height": 720,
      "bitrate_kbps": 2800,
      "audio_kbps": 128,
      "playlist_key": "videos/01a25be0-206e-764b-add1-f1b1e9fa8d69/cmaf/v_720p/playlist.m3u8",
      "size_bytes": 2819955,
      "created_at": "2026-12-10T00:05:00Z"
    }
  ],
  "stage_timings_ms": {
    "download": 1100,
    "transcode": 18200,
    "package": 2400,
    "upload": 1500
  },
  "worker_id": "py-worker-01",
  "attempt": 1
}
```

#### 7. `POST .../fail` & `POST .../release` & `GET .../status`
```json
POST /v1/internal/workers/jobs/{job_id}/fail
{ "error": "ffmpeg exited with code 1", "retryable": true, "retry_after_secs": 15, "worker_id": "py-worker-01", "attempt": 1 }

POST /v1/internal/workers/jobs/{job_id}/release
{ "reason": "spot_preemption_notice", "defer_after_secs": 5, "worker_id": "py-worker-01", "attempt": 1 }

GET /v1/internal/workers/jobs/{job_id}/status
-> 200 OK { "state": "active" }
```

> **Production Reference Implementation:** See [`examples/custom-python-worker/worker.py`](../examples/custom-python-worker/worker.py) for a complete stdlib-only reference worker that disables 3xx HTTP redirects (`_NoRedirectHandler`), prevents FFmpeg pipe deadlocks, handles `SIGTERM` + heartbeat cancellation cleanly (calling `/cleanup` rather than `/fail` on cancel), and backs off exponentially on transient control-plane errors. Built-in `stream-worker` also enforces `.redirect(Policy::none())` + bounded downloads (`STREAM_WORKER__MAX_DOWNLOAD_BYTES`, default `64 GiB`).

### Reference Python Custom Worker Loop Skeleton
```python
import time, uuid, requests
from datetime import datetime, timezone

CP = "https://cp.internal"
TOKEN = "<STREAM_WORKER_CONTROL_TOKEN>"
WORKER_ID = f"py-worker-{uuid.uuid4().hex[:8]}"

while True:
    r = requests.post(f"{CP}/v1/internal/workers/jobs/claim",
        headers={"Authorization": f"Bearer {TOKEN}"},
        json={"worker_id": WORKER_ID, "executor_kind": "custom-py", "max_concurrent_jobs": 2, "lease_secs": 120},
        timeout=15)
    if r.status_code == 204:
        time.sleep(2)
        continue
    r.raise_for_status()
    m = r.json()
    job_id, vid, lease_tok = m["job_id"], m["video_id"], m["lease_token"]
    hb_headers = {"Authorization": f"Bearer {lease_tok}"}

    # Always send BOTH worker_id AND lease_secs >= 60 on every heartbeat!
    hb = requests.post(f"{CP}{m['callbacks']['heartbeat_url']}", headers=hb_headers,
        json={"worker_id": WORKER_ID, "active_jobs": 1, "max_concurrent_jobs": 2, "lease_secs": 120},
        timeout=10).json()
    if hb["status"] == "cancel":
        continue

    # Sign output uploads (returns targets[].put_url)
    up = requests.post(f"{CP}{m['callbacks']['presign_uploads_url']}", headers=hb_headers,
        json={"keys": [f"videos/{vid}/cmaf/master.m3u8"], "worker_id": WORKER_ID, "attempt": m["attempt"]},
        timeout=10).json()
    # PUT artifacts to up["targets"][0]["put_url"]...

    # Complete with strict Rendition schema (id, video_id, codec='h264', created_at)
    requests.post(f"{CP}{m['callbacks']['complete_url']}", headers=hb_headers, json={
        "ok": True, "duration_secs": 10.0, "source_width": 1280, "source_height": 720,
        "has_dash": False, "encryption_mode": "none",
        "renditions": [{
            "id": str(uuid.uuid4()), "video_id": vid, "profile_name": "720p",
            "codec": "h264", "audio_codec": "aac", "width": 1280, "height": 720,
            "bitrate_kbps": 2800, "audio_kbps": 128,
            "playlist_key": f"videos/{vid}/cmaf/v_720p/playlist.m3u8",
            "size_bytes": 102400, "created_at": datetime.now(timezone.utc).isoformat()
        }],
        "worker_id": WORKER_ID, "attempt": m["attempt"]
    }, timeout=15).raise_for_status()
```

---

## 4. High-Performance Media Pipeline (Zero-Copy GPU, Distributed GOP DAG & Direct fMP4)

- **Runtime GPU Probe & Zero-Copy Scaling (`stream-media`):** On startup/claim, workers probe `ffmpeg -encoders` and run bounded hardware capability checks:
  - **NVIDIA CUDA/NVENC:** Decodes on GPU and scales via `scale_cuda` zero-copy filtergraphs (`h264_nvenc` with `p1..=p7` presets mapped internally by `stream-media` from `ultrafast`..`veryslow`; config and manifest validation rejects raw `p1..p7` strings).
  - **Intel QSV:** Hardware decode + `scale_qsv` (`h264_qsv`).
  - **Linux VAAPI:** Hardware decode + `scale_vaapi` (`h264_vaapi` via `VAAPI_DEVICE`).
  - **macOS VideoToolbox & Fallback:** `h264_videotoolbox` or automatic fallback to CPU `libx264` when a hardware probe fails.
- **ABR Ladder Orientation Note:** Custom worker ABR rung selectors should compare source **long/short edge** (`max(display_w, display_h)` or orientation-aware box scaling) against profile `(max_width, max_height)` rather than `source_height` alone, so `1920x806` widescreen cinema (`1080p` width, `806` height) and portrait `1080x1920` sources do not accidentally drop the `1080p` rung.
- **Distributed GOP Chunk DAG (`distributed_chunking = true`):** Long videos (`>= distributed_split_min_secs`, default `300s`) split cleanly at GOP keyframes (`split` -> `POST /fanout` -> parallel `chunk` jobs across multiple workers -> `POST /chunk-complete` -> `stitch` direct CMAF fMP4 concat + packaging -> `POST /complete`).
- **Direct fMP4 CMAF Packaging:** Uses `frag_keyframe+empty_moov+default_base_moof` direct CMAF concat without redundant `-movflags +faststart` full-file rewrites.

---

## 5. Cloud-Native Dispatch & Queue Adapters

- **AWS ECS (`ecs_task`):** Resolves SigV4 credentials through the native chain (`static env` → `ECS Task Role AWS_CONTAINER_CREDENTIALS_*` → `EKS IRSA AWS_WEB_IDENTITY_TOKEN_FILE` → `EC2 IMDSv2`) with `X-Amz-Security-Token` pre-expiry refresh, signs using the endpoint URL's canonical URI path (supporting custom path-prefixed endpoints), and **fails closed** before sending any unsigned `RunTask` HTTP request.
- **Kubernetes (`kubernetes_job` / `eks`):** Uses `STREAM_K8S_BEARER_TOKEN` or dynamically watches `/var/run/secrets/kubernetes.io/serviceaccount/token` + `ca.crt`, mounts `k8s_scratch_dir_env` directly into the Job `emptyDir` scratch volume, runs worker containers with `readOnlyRootFilesystem: true`, and sanitizes `metadata.labels` to RFC 1123 limits.
- **Queue Wakeups (`[queue]`):** Defaults to durable PostgreSQL/SQLite polling + `LISTEN job_enqueued`, with optional `redis_streams` (TLS `rediss://`, `AUTH`, `XGROUP`/`XREADGROUP`/`XACK`; under `security.hardened = true`, requires TLS and forbids `queue.allow_private_endpoints`) and `http_bridge` (`publish`/`receive`/`ack` webhooks, `2 MiB` bounded receive body) wakeups fenced by SQL CAS leases.
