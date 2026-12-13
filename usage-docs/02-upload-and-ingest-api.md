# 02 — Upload & Video Ingestion API Reference

This document covers creating videos, uploading source media via **Single `PUT`**, **TUS resumable**, **direct presigned `PUT`**, or **multipart presigned** strategies, exact JSON request/response payloads, client progress reporting, listing/inspecting/deleting videos, per-tenant quota admission, and webhook delivery.

> **Authentication Header:** Unless `[auth].mode = "disabled"`, pass either `Authorization: Bearer <token-or-key>` or `X-API-Key: <key>` on every Control Plane request. Roles allowed to upload/delete: `admin`, `operator`, or `uploader` (`writer` alias is also accepted). `viewer` roles receive `403 Forbidden`.

> **Critical Client Gotchas (Verify Before Integrating):**
> 1. **`video_id` vs `id`:** `POST /v1/videos` and `POST /v1/uploads/{upload_id}/complete` return **`video_id`**, whereas `GET /v1/videos` and `GET /v1/videos/{id}` return **`id`** (and omit `video_id`).
> 2. **`Idempotency-Key` Validation:** Strictly enforced as **`1..=128` printable ASCII bytes** (do **not** construct keys from unbounded raw filenames or non-ASCII text — generate a compact token like `vss-<timestamp>-<random>`).
> 3. **S3 `multipart_presigned` Credentials Requirement:** When `storage.backend = "s3"`, native `multipart_presigned` requires static `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY` (or a saved S3/R2 `StorageProfile`). Under IAM Task Roles / IRSA / IMDSv2 without static keys, `POST /v1/videos` with `"upload_strategy": "multipart_presigned"` gracefully degrades to `"upload_method": "tus"`, whereas `"upload_strategy": "presigned"` works directly with IAM Roles up to **5 GiB**! Always inspect `upload_method` in the `201` response.

---

## 1. Create Video & Initialize Upload (`POST /v1/videos`)

Creates a `videos` metadata row, initializes an `upload_sessions` entry, and returns upload coordinates according to the selected strategy (and optional storage profile `upload_mode` policy).

### Request Headers

| Header | Required | Notes |
| :--- | :--- | :--- |
| `Content-Type` | Optional | `application/json` when sending JSON body (optional for empty/TUS-creation-only calls). |
| `Tus-Resumable` | Conditional | Set `"1.0.0"` to use TUS v1.0.0 protocol semantics (`Location`, `Tus-Resumable` headers). Cannot be combined with `upload_strategy: "presigned"` or `"multipart_presigned"`. |
| `Upload-Length` | Conditional | **Required** byte length header for TUS creation (alternative to JSON `size_bytes`; `0` allowed for zero-byte uploads; deferred/unknown upload length is not supported). |
| `Upload-Metadata` | Optional | Comma-separated TUS base64 `key value` pairs (`title`, `filename`, `webhook_url`, `fingerprint`, `filetype`, `storage_target`). Max 4 KiB / 16 pairs. |
| `Idempotency-Key` | Optional | **Must be `1..=128` printable ASCII characters (`0x20..=0x7E`).** Prevents duplicate video creation on client retries (scoped to tenant + SHA-256 of request body; reusing a key with different body returns `409 Conflict`). |
| `X-Tenant-ID` / `X-Tenant-Hint` | Optional (Admin only) | Assigns tenant when auth is disabled or caller has `admin` role. Ignored/enforced for tenant-scoped callers. |

### JSON Body Parameters

| Field | Type | Required | Default | Constraints & Behavior |
| :--- | :--- | :--- | :--- | :--- |
| `title` | `String` | Optional | `None` | Max 256 bytes. |
| `filename` | `String` | Optional | `None` | Max 256 bytes; file extension is sanitized and used for raw object extension. |
| `webhook_url` | `String` | Optional | `None` | Per-video completion/failure webhook (overrides `[webhooks].url`). Max 2048 bytes; SSRF-checked unless `webhooks.allow_private_urls = true`. |
| `upload_strategy` | `String` | Optional | Profile `upload_mode` or `"tus"` | `"tus"`, `"presigned"`, or `"multipart_presigned"`. **Note:** If target storage profile sets `upload_mode: "proxy"`, sending `"presigned"` or `"multipart_presigned"` fails with `400 Bad Request`. |
| `storage_target` | `String` | Optional | Caller tenant/global default profile | Must match `[a-z0-9-_]+` (1–64 chars). Non-admin tenants cannot target another tenant's BYOS profile (`403 Forbidden`). |
| `size_bytes` | `u64` | Conditional | `None` | **Required (`> 0`)** for `"presigned"` and `"multipart_presigned"`; bounded by `server.max_upload_bytes`. |
| `upload_fingerprint` | `String` | Optional | `None` | Client file fingerprint (max 256 chars). When `idempotency_key` is omitted and `size_bytes > 0` with resumption enabled, repeated `POST /v1/videos` returns `200 OK` resuming the active incomplete session (`resumed: true`) if strategies match. |
| `content_type` | `String` | Optional | `None` | Informational MIME type (`tus` metadata `filetype`). |

### Exact Response Examples (`201 Created`, or `200 OK` on Resumed/Idempotent Replay)

#### Variant 1: `upload_method = "presigned"`
```json
{
  "video_id": "01a25bdd-1834-7560-9fab-493813dd05a6",
  "upload_id": "01a25bdd-1834-7560-9fab-4939c1ef2201",
  "storage_location": "s3",
  "upload_url": "https://s3.us-east-1.amazonaws.com/media-bucket/uploads/01a25bdd-.../presigned?X-Amz-Algorithm=AWS4-HMAC-SHA256&...",
  "upload_method": "presigned",
  "presigned_put": {
    "method": "PUT",
    "url": "https://s3.us-east-1.amazonaws.com/media-bucket/uploads/01a25bdd-.../presigned?X-Amz-Algorithm=AWS4-HMAC-SHA256&...",
    "headers": []
  },
  "complete_url": "/v1/uploads/01a25bdd-1834-7560-9fab-4939c1ef2201/complete"
}
```

#### Variant 2: `upload_method = "multipart_presigned"`
```json
{
  "video_id": "01a25bde-0001-7000-8000-000000000001",
  "upload_id": "01a25bde-0001-7000-8000-000000000002",
  "storage_location": "r2",
  "upload_url": "/v1/uploads/01a25bde-0001-7000-8000-000000000002/parts",
  "upload_method": "multipart_presigned",
  "multipart_upload_id": "2~ExampleMultipartIdFromS3OrR2",
  "parts_url": "/v1/uploads/01a25bde-0001-7000-8000-000000000002/parts",
  "complete_url": "/v1/uploads/01a25bde-0001-7000-8000-000000000002/complete",
  "resumed": false,
  "upload_offset": 0,
  "uploaded_parts": []
}
```

#### Variant 3: `upload_method = "tus"`
```json
{
  "video_id": "01a25bdb-e7b1-75fe-b84e-0a3a4ceffcad",
  "upload_id": "01a25bdb-e7b1-75fe-b84e-0a3b88805b5f",
  "storage_location": "s3",
  "upload_url": "/v1/uploads/01a25bdb-e7b1-75fe-b84e-0a3b88805b5f",
  "upload_method": "tus"
}
```

---

## 2. Four Supported Upload Flows

### Option A: Single `PUT` Convenience Upload (`PUT /v1/uploads/{upload_id}`)
After `POST /v1/videos` returns `"upload_method": "tus"` (`PUT /v1/uploads/{upload_id}` automatically finalizes the file, writes raw object, and enqueues the transcode job — do **not** call `/complete` after a single `PUT`):
```bash
CREATE=$(curl -fsS -X POST "https://api.example.com/v1/videos" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: vss-$(date +%s)-1" \
  -d '{"title":"smoke-test","filename":"video.mp4","upload_strategy":"tus"}')
UPLOAD_PATH=$(echo "$CREATE" | jq -r '.upload_url')

curl -fsS -X PUT "https://api.example.com${UPLOAD_PATH}" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/octet-stream" \
  --data-binary @video.mp4
```
Response (`200 OK`):
```json
{ "video_id": "01a25bdb-e7b1-75fe-b84e-0a3a4ceffcad", "status": "queued" }
```

### Option B: Resumable TUS v1.0.0 Chunked Upload (`PATCH`)
1. Discover limits (optional): `OPTIONS /v1/videos` returns `Tus-Resumable: 1.0.0`, `Tus-Version: 1.0.0`, `Tus-Extension: creation`, `Tus-Max-Size: 5368709120`.
2. Initialize via TUS headers (or JSON `"upload_strategy": "tus"`):
   ```bash
   curl -fsSI -X POST "https://api.example.com/v1/videos" \
     -H "Authorization: Bearer $TOKEN" \
     -H "Tus-Resumable: 1.0.0" \
     -H "Upload-Length: 10485760" \
     -H "Upload-Metadata: filename dmlkZW8ubXA0,title TXkgVmlkZW8="
   ```
3. Query current offset before resuming:
   ```bash
   curl -fsSI "https://api.example.com/v1/uploads/${UPLOAD_ID}" \
     -H "Authorization: Bearer $TOKEN" \
     -H "Tus-Resumable: 1.0.0"
   # Reads `Upload-Offset` and `Upload-Length` headers
   ```
4. Stream chunks (`Content-Type: application/offset+octet-stream` and matching `Upload-Offset` are **required**):
   ```bash
   curl -fsS -X PATCH "https://api.example.com/v1/uploads/${UPLOAD_ID}" \
     -H "Authorization: Bearer $TOKEN" \
     -H "Tus-Resumable: 1.0.0" \
     -H "Upload-Offset: 0" \
     -H "Content-Type: application/offset+octet-stream" \
     --data-binary @chunk_0.bin
   ```
   When cumulative `Upload-Offset == Upload-Length`, the final `PATCH` returns **`204 No Content`** (`Upload-Offset: <len>`) and atomically finalizes the raw source object and queues the transcode job.

### Option C: Direct Presigned `PUT` (`presigned` — Zero Proxy Bandwidth, up to 5 GiB)
1. Initialize session:
   ```bash
   INIT=$(curl -fsS -X POST "https://api.example.com/v1/videos" \
     -H "Authorization: Bearer $TOKEN" \
     -H "Content-Type: application/json" \
     -H "Idempotency-Key: vss-$(date +%s)-presigned" \
     -d "{\"title\":\"movie\",\"filename\":\"movie.mp4\",\"size_bytes\":$(wc -c < movie.mp4),\"upload_strategy\":\"presigned\"}")
   UPLOAD_ID=$(echo "$INIT" | jq -r '.upload_id')
   PUT_URL=$(echo "$INIT" | jq -r '.presigned_put.url')
   ```
2. Upload binary directly from client/browser to `presigned_put.url` (note: do **not** send your API `Authorization` header to S3!):
   ```bash
   curl -fsS -X PUT "$PUT_URL" --upload-file movie.mp4
   ```
3. Notify Control Plane to promote `uploads/{id}/presigned` -> `videos/{vid}/raw/source.{ext}` and queue transcoding:
   ```bash
   curl -fsS -X POST "https://api.example.com/v1/uploads/${UPLOAD_ID}/complete" \
     -H "Authorization: Bearer $TOKEN" \
     -H "Content-Type: application/json" \
     -d '{}'
   ```
   Response (`200 OK`):
   ```json
   { "video_id": "01a25bdd-1834-7560-9fab-493813dd05a6", "status": "queued" }
   ```
   > **S3 Bucket CORS Required for Browser `PUT`:** Allow `PUT`, `POST`, `GET`, `HEAD`, headers `["*"]`, and expose `["ETag"]` for exact UI origins.

### Option D: Large-File Direct Multipart Presigned (`multipart_presigned`)
> Check that `"upload_method": "multipart_presigned"` was returned in step 1 (if `"tus"` was returned instead because static S3 keys are absent, follow Option B!).
1. Initialize with `"size_bytes": 1073741824, "upload_strategy": "multipart_presigned"`.
2. Request signed part URLs (1–100 parts per call, valid part numbers `1..=10000`, already-completed parts omitted):
   ```http
   POST /v1/uploads/{upload_id}/parts
   Content-Type: application/json
   Authorization: Bearer <token>

   {
     "part_numbers": [1, 2, 3],
     "part_size_bytes": 8388608,
     "part_sizes": { "3": 4194304 }
   }
   ```
   Response (`200 OK`):
   ```json
   {
     "upload_id": "01a25bde-...",
     "parts": [
       { "part_number": 1, "method": "PUT", "url": "https://...", "headers": [] },
       { "part_number": 2, "method": "PUT", "url": "https://...", "headers": [] },
       { "part_number": 3, "method": "PUT", "url": "https://...", "headers": [] }
     ]
   }
   ```
3. Upload parts directly to object storage (`ETag` response header from S3 **must** be exposed via bucket CORS `ExposeHeaders: ["ETag"]`).
4. Complete multipart assembly:
   ```json
   POST /v1/uploads/{upload_id}/complete
   {
     "parts": [
       { "part_number": 1, "etag": "\"abc123\"", "size_bytes": 8388608 },
       { "part_number": 2, "etag": "\"def456\"", "size_bytes": 8388608 },
       { "part_number": 3, "etag": "\"ghi789\"", "size_bytes": 4194304 }
     ]
   }
   ```

### Client-Side Progress Reporting (`POST /v1/uploads/{upload_id}/progress`)
For direct-to-object-storage flows (`presigned` and `multipart_presigned`) where bytes bypass the Control Plane, clients can periodically report upload progress and refresh sliding upload retention so `/admin/` shows live progress bars:
```json
POST /v1/uploads/{upload_id}/progress
{
  "received_bytes": 52428800,
  "progress_pct": 50,
  "stage_detail": "uploading_parts"
}
```
- Returns `200 OK` `{ upload_id, video_id, received_bytes, progress_pct }` (`received_bytes` clamped to `total_bytes` when known, `progress_pct` clamped to `0..=100`).
- **Quota Enforcement:** `POST /v1/videos` and upload completion check per-tenant `TenantQuota` ceilings (`max_storage_bytes`, `max_concurrent_uploads`, `max_active_jobs`), while workers check `max_video_duration_secs` and `max_source_pixels` right after `ffprobe` inspection.

---

## 3. List, Inspect & Delete Videos (`/v1/videos`)

### `GET /v1/videos`
| Query Parameter | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `limit` | `u32` | Optional | `50` | Clamped to `1..=200`. |
| `offset` | `u32` | Optional | `0` | Offset pagination (used when `cursor` is omitted). |
| `cursor` | `String` | Optional | `None` | Keyset cursor returned as `next_cursor` from previous page. |
| `tenant_id` | `String` | Optional | Caller tenant | Admin-only tenant filter (ignored/overridden by non-admin caller scope). |

Example Response (`200 OK` — note items use **`id`**, not `video_id`, and `renditions` is omitted on list calls):
```json
{
  "videos": [
    {
      "id": "01a25bec-15f2-7097-91e5-f09b91f8ace8",
      "tenant_id": "acme-prod",
      "title": "Demo 1080p",
      "original_filename": "input_video.mp4",
      "source_type": "vod_upload",
      "storage_location": "s3",
      "manifest_mode": "vod",
      "status": "ready",
      "progress_pct": 100,
      "stage_detail": "ready",
      "has_dash": true,
      "duration_secs": 32.8,
      "source_width": 1920,
      "source_height": 1080,
      "hls_url": "/streams/01a25bec-15f2-7097-91e5-f09b91f8ace8/master.m3u8",
      "dash_url": "/streams/01a25bec-15f2-7097-91e5-f09b91f8ace8/manifest.mpd",
      "poster_url": "/streams/01a25bec-15f2-7097-91e5-f09b91f8ace8/poster.jpg",
      "storyboard_vtt_url": "/streams/01a25bec-15f2-7097-91e5-f09b91f8ace8/storyboard.vtt",
      "watch_url": "/watch/01a25bec-15f2-7097-91e5-f09b91f8ace8",
      "direct_hls_url": null,
      "direct_dash_url": null,
      "playback_token": "1796842531.f46a2ddba792f2bd4213f87153f00b06e8574f6637618e04092c7c1e7fdaa36d",
      "error_message": null,
      "created_at": "2026-12-09T17:48:48.585194Z",
      "updated_at": "2026-12-09T17:54:15.078999Z"
    }
  ]
}
```
> **Client Polling Note:** Every `GET /v1/videos` and `GET /v1/videos/{id}` call mints a **fresh timestamped `playback_token`** (`<exp_unix>.<hmac>`). Frontend polling loops updating state while a user is watching a `ready` video should **ignore `playback_token` changes** so the HLS/DASH player does not reload from `0:00` every poll interval.

### `GET /v1/videos/{id}`
Returns the same `VideoResponse` shape plus full `renditions` array:
- `status`: `uploading` | `queued` | `processing` | `deleting` | `ready` | `failed`
- `renditions`: `[{ id, video_id, profile_name, codec, audio_codec, width, height, bitrate_kbps, audio_kbps, playlist_key, size_bytes, created_at }]`

### `DELETE /v1/videos/{id}`
Marks the video `deleting` immediately, cancels active transcode jobs (including remote heartbeats), invalidates `ReadyStatusCache` + `ManifestCache`, broadcasts cluster invalidation, and enqueues an outbox `deletion_jobs` record for durable async storage purge (`204 No Content`).

---

## 4. Webhook Event Payloads

Events delivered to `video.webhook_url` (or fallback `[webhooks].url`):
- `video.ready`, `video.failed` (expired incomplete uploads emit `video.failed` with `error: "upload expired"`)
- Signed with HMAC-SHA256 when `[webhooks].secret` is configured (`X-Stream-Signature: sha256=<hex>` and `X-Stream-Timestamp: <unix>` headers). Verification computes `HMAC_SHA256(secret, "{timestamp}.{raw_body}")`:

```python
import hmac, hashlib

def verify_webhook(secret: str, timestamp: str, raw_body: bytes, sig_header: str) -> bool:
    signed_payload = f"{timestamp}.".encode() + raw_body
    expected = "sha256=" + hmac.new(secret.encode(), signed_payload, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig_header)
```
