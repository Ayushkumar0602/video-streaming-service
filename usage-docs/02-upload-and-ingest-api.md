# 02 — Upload & Video Ingestion API Reference

This document covers creating videos, uploading source media via **Single `PUT`**, **TUS resumable**, **direct presigned PUT**, or **multipart presigned** strategies, client progress reporting, completing/listing/inspecting/deleting videos, per-tenant quota admission, and webhook delivery.

> **Authentication Header:** Unless `[auth].mode = "disabled"`, pass either `Authorization: Bearer <token-or-key>` or `X-API-Key: <key>` on every control-plane request. Roles allowed to upload/delete: `admin`, `operator`, or `uploader` (`writer` alias is also accepted). `viewer` roles receive `403 Forbidden`.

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
| `Idempotency-Key` | Optional | Prevents duplicate video creation on client retries (scoped to tenant + request body hash). |
| `X-Tenant-ID` / `X-Tenant-Hint` | Optional (Admin only) | Assigns tenant when auth is disabled or caller has `admin` role. Ignored/enforced for tenant-scoped callers. |

### JSON Body Parameters

| Field | Type | Required | Default | Constraints & Behavior |
| :--- | :--- | :--- | :--- | :--- |
| `title` | `String` | Optional | `None` | Max 256 bytes. |
| `filename` | `String` | Optional | `None` | Max 256 bytes; file extension is sanitized and used for raw object extension. |
| `webhook_url` | `String` | Optional | `None` | Per-video completion/failure webhook (overrides `[webhooks].url`). Max 2048 bytes; SSRF-checked unless `webhooks.allow_private_urls = true`. |
| `upload_strategy` | `String` | Optional | Profile `upload_mode` or `"tus"` | `"tus"`, `"presigned"`, or `"multipart_presigned"`. **Note:** If target storage profile sets `upload_mode: "proxy"`, sending `"presigned"` or `"multipart_presigned"` fails with `400 Bad Request`. |
| `storage_target` | `String` | Optional | Caller tenant/global default profile | Must match `[a-z0-9-_]+` (1–64 chars). Non-admin tenants cannot target another tenant's BYOS profile. |
| `size_bytes` | `u64` | Conditional | `None` | **Required (`> 0`)** for `"presigned"` and `"multipart_presigned"`; bounded by `server.max_upload_bytes`. |
| `upload_fingerprint` | `String` | Optional | `None` | Client file fingerprint (max 256 chars). When `size_bytes > 0` and resumption is enabled, repeated `POST /v1/videos` returns `200 OK` resuming the active incomplete session (`resumed: true`). |
| `content_type` | `String` | Optional | `None` | Informational MIME type (`tus` metadata `filetype`). |

### Response (`201 Created`, or `200 OK` on Resumed/Idempotent Replay)

| Field | Always Present | Meaning |
| :--- | :--- | :--- |
| `video_id` | Yes | Unique video identifier (`vid_...`). |
| `upload_id` | Yes | Upload session identifier. |
| `storage_location` | Yes | Selected storage backend/profile ID (`local`, `r2`, custom BYOS ID). |
| `upload_url` | Yes | `/v1/uploads/{upload_id}` for `tus`, `/v1/uploads/{upload_id}/parts` for `multipart_presigned`, or the direct presigned PUT URL for `presigned` (`Location` points to `/v1/uploads/{id}/complete` in `presigned`). |
| `upload_method` | Yes | `"tus"`, `"presigned"`, or `"multipart_presigned"`. |
| `presigned_put` | When `"presigned"` | `{ method: "PUT", url: "https://...", headers: [...] }` for direct client `PUT` to object storage. |
| `multipart_upload_id` | When `"multipart_presigned"` | Backing S3/R2/GCS multipart upload ID. |
| `parts_url` | When `"multipart_presigned"` | Relative path `/v1/uploads/{upload_id}/parts`. |
| `complete_url` | When `"presigned"` or `"multipart_presigned"` | Relative path `/v1/uploads/{upload_id}/complete`. |
| `resumed` / `upload_offset` / `uploaded_parts` | On resumption | Resume state (`upload_offset` for TUS, `uploaded_parts` numbers for multipart). |

---

## 2. Four Supported Upload Flows

### Option A: Single `PUT` Convenience Upload (Simplest for API / Scripts)
After `POST /v1/videos` with `upload_strategy: "tus"` (or omitted on `"local"`):
```bash
curl -fsS -X PUT "http://127.0.0.1:8080/v1/uploads/${UPLOAD_ID}" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/octet-stream" \
  --data-binary @video.mp4
```
Automatically finalizes the file and enqueues transcode job (`200 OK` `{ "video_id": "...", "status": "queued" }`).

### Option B: Resumable TUS v1.0.0 Chunked Upload (`PATCH`)
1. Discover limits (optional): `OPTIONS /v1/videos` returns `Tus-Resumable`, `Tus-Version`, `Tus-Extension: creation`, `Tus-Max-Size`.
2. Query current offset before resuming:
   ```bash
   curl -fsSI "http://127.0.0.1:8080/v1/uploads/${UPLOAD_ID}" \
     -H "Tus-Resumable: 1.0.0"
   # Reads `Upload-Offset` and `Upload-Length` headers
   ```
3. Stream chunks (`Content-Type: application/offset+octet-stream` is **required**):
   ```bash
   curl -fsS -X PATCH "http://127.0.0.1:8080/v1/uploads/${UPLOAD_ID}" \
     -H "Tus-Resumable: 1.0.0" \
     -H "Upload-Offset: 0" \
     -H "Content-Type: application/offset+octet-stream" \
     --data-binary @chunk_0.bin
   ```
   When cumulative `Upload-Offset == Upload-Length`, the final `PATCH` (`204 No Content`) atomically finalizes the raw source object and queues the transcode job.

### Option C: Direct Presigned PUT (`presigned` — Zero Proxy Bandwidth)
1. Initialize session:
   ```bash
   POST /v1/videos  -> {"size_bytes": 52428800, "upload_strategy": "presigned", "filename": "movie.mp4"}
   ```
2. Upload binary directly from client/browser to `presigned_put.url`:
   ```bash
   curl -fsS -X PUT "$PRESIGNED_URL" --upload-file movie.mp4
   ```
3. Notify server to verify size and queue transcoding:
   ```bash
   POST /v1/uploads/${UPLOAD_ID}/complete
   ```

### Option D: Large-File Direct Multipart Presigned (`multipart_presigned`)
1. Initialize with `"size_bytes": 1073741824, "upload_strategy": "multipart_presigned"`.
2. Request signed part URLs (1–100 parts per call, valid part numbers `1..=10000`, already-completed parts omitted):
   ```json
   POST /v1/uploads/{upload_id}/parts
   {
     "part_numbers": [1, 2, 3],
     "part_size_bytes": 8388608,
     "part_sizes": { "3": 4194304 }
   }
   ```
   - `part_numbers`: `Vec<u32>` (**Required**, `1..=100` items).
   - `part_size_bytes` / `part_sizes`: `Optional` per-part sizes passed to S3 presigner.
3. Upload parts directly to object storage (`ETag` returned in each S3 response).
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
| `offset` | `u32` | Optional | `0` | Offset pagination (ignored or secondary when `cursor` used). |
| `cursor` | `String` | Optional | `None` | Keyset cursor returned as `next_cursor` from previous page. |
| `tenant_id` | `String` | Optional | Caller tenant | Admin-only tenant filter (ignored/overridden by non-admin caller scope). |

### `GET /v1/videos/{id}`
Returns full `VideoResponse`:
- `status`: `uploading` | `queued` | `processing` | `deleting` | `ready` | `failed`
- `progress_pct` (`0..=100`), `stage_detail`, `duration_secs`, `source_width`, `source_height`, `has_dash`, `storage_location`
- `hls_url` (`/streams/{id}/master.m3u8`), `dash_url`, `poster_url`, `storyboard_vtt_url`, `watch_url` (`/watch/{id}`)
- `direct_hls_url`, `direct_dash_url` (only populated when `auth.allow_public_streams = true` and storage has `public_base_url`; automatically suppressed as `null` on private streams)
- `playback_token` (signed `?token=...` automatically populated when `allow_public_streams = false` and HMAC signing secret is configured)
- `renditions`: `[{ profile_name, width, height, bitrate_kbps, codec, playlist_key }]`

### `DELETE /v1/videos/{id}`
Marks the video `deleting` immediately, cancels active transcode jobs (including remote heartbeats), invalidates `ReadyStatusCache` + `ManifestCache`, broadcasts cluster invalidation, and enqueues an outbox `deletion_jobs` record for durable async storage purge (`204 No Content`).

---

## 4. Webhook Event Payloads

Events delivered to `video.webhook_url` (or fallback `[webhooks].url`):
- `video.ready`, `video.failed` (expired incomplete uploads emit `video.failed` with `error: "upload expired"`)
- Signed with HMAC-SHA256 when `[webhooks].secret` is configured (`X-Stream-Signature: sha256=<hex>` and `X-Stream-Timestamp: <unix>` headers). Verification computes `sha256(secret, "{timestamp}.{body}")`.
