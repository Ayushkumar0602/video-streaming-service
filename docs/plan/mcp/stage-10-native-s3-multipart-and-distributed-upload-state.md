# Stage 10: Native S3 Multipart Uploads, Cross-Pod Upload Consistency & Orphan Sweeper

> **Goal:** Eliminate the O(N²) S3 `LIST`/`STAT` storm and 2x full-file re-download/re-upload inside `finalize_s3_upload`, replace process-local `UploadLockRegistry` with distributed-safe atomic DB offset CAS, support direct client presigned multipart uploads (zero API bandwidth cost), and sweep abandoned uploads automatically.

**Addresses Audit Flaws:** Flow A (`append_s3_chunk` O(N²) `list`+`stat`, `finalize_s3_upload` 2x copy blocking HTTP `PATCH`/`PUT`, process-local `UploadLockRegistry`, TOCTOU in `put_upload`, unbounded chunk read stall, leaked abandoned upload storage).

---

## 1. Root Problem & Performance Comparison

| Metric (4 GB Upload @ 8 MiB chunks = 500 chunks) | Current S3 Implementation | Stage 10 Native Multipart | Direct Presigned Mode |
| :--- | :--- | :--- | :--- |
| **S3 `LIST` + `HEAD` calls** | **~125,500 calls** (O(N²)) | **0 extra LIST/HEAD calls** (O(1)) | **0 calls through API** |
| **Data copied by API pod** | **8 GB** (4 GB in + 4 GB finalize re-copy) | **4 GB** (streamed once via `UploadPart`) | **0 GB** (direct client -> S3) |
| **Finalize `PATCH` blocking time** | Minutes (downloads & re-uploads 4 GB!) | **~100 ms** (`CompleteMultipartUpload`) | **~100 ms** (`CompleteMultipartUpload`) |
| **Multi-pod API safety** | Unsafe (`UploadLockRegistry` is local RAM) | Safe (DB CAS `received_bytes` + S3 part #s) | Safe (stateless presign + DB CAS) |

---

## 2. Architecture & SOLID Design

### Port Contracts (`stream-core`)
- **`UploadSession` extension (`crates/stream-core/src/domain.rs` + migration `0003_upload_parts.sql`):**
  - Keep `upload_sessions.storage_upload_id` for the S3 `MultipartUploadId`.
  - Add `upload_parts` table: `(upload_id TEXT, part_number INTEGER, offset_start INTEGER, size_bytes INTEGER, etag TEXT, PRIMARY KEY (upload_id, part_number))`.
- **Atomic Offset Claiming (`MetadataStore` in `stream-core::ports`):**
  - Add `compare_and_advance_upload_offset(upload_id, expected_offset, new_offset, completed_at) -> CoreResult<UploadAdvanceResult>`:
    ```sql
    UPDATE upload_sessions
    SET received_bytes = ?1, completed = ?2, completed_at = ?3, updated_at = ?4
    WHERE id = ?5 AND received_bytes = ?6 AND completed = 0
    ```
    Works identically across 1 pod (SQLite) or N pods (Postgres) without distributed Redis locks!
- **Multipart Port Seam (`UploadCoordinator` / `StorageBackend`):**
  - Extend `StorageBackend` (or dedicated `MultipartUploadStorage` trait) cleanly so `S3MultipartStrategy` executes native S3 `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, and `AbortMultipartUpload` (via `aws-sdk-s3` or OpenDAL's multipart writer handle).

---

## 3. Detailed Implementation Tasks & Edge Cases

### Task 1: Schema Migration & Distributed-Safe Offset Locking (`stream-core`, `stream-metadata`)
- **Migration `0003_upload_parts.sql`:**
  - `CREATE TABLE IF NOT EXISTS upload_parts (...)` indexed by `(upload_id, part_number)`.
  - Add `expires_at TEXT` / index `idx_upload_sessions_incomplete (completed, updated_at)` for O(log N) orphan sweeping.
- **MetadataStore methods:**
  - `claim_upload_slot(upload_id, expected_offset) -> CoreResult<()>` (or `record_upload_part` + `list_upload_parts` + `compare_and_advance_upload_offset`).
  - **Edge Case — Two Simultaneous `PATCH` or `PUT` Requests Across Different API Pods:**
    - Instead of relying solely on in-process `UploadLockRegistry`, add a short lease column `active_writer_until` or `in_flight_token` in `upload_sessions` (`SET in_flight_token = ?1, updated_at = ?2 WHERE id = ?3 AND received_bytes = ?4 AND completed = 0 AND (in_flight_token IS NULL OR updated_at <= stale_cutoff)`). A racing second pod immediately gets `409 Conflict` instead of overwriting S3 parts or double-writing local staging!

### Task 2: Native S3 Multipart & Zero-Re-Copy Finalization (`stream-storage`)
- **Files:** `crates/stream-storage/src/{lib.rs,upload.rs}`, `crates/stream-storage/Cargo.toml`
- **S3 Minimum Part Size Edge Case (CRITICAL S3 Rule!):**
  - S3 requires every part *except the final part* in a multipart upload to be **`>= 5 MiB`** (`5 * 1024 * 1024` bytes), otherwise `CompleteMultipartUpload` fails with `EntityTooSmall`!
  - **Clean LLD Handling (`S3BufferOrMultipart`):**
    1. Track `part_number = recorded_parts.len() + 1`.
    2. If a client sends chunks `< 5 MiB` (e.g. `512 KiB` test chunks in `tus`!) and it is NOT the final chunk (`new_offset < total_bytes`):
       - **Solution A (Cleanest & Universal):** Write small tail/sub-5MiB chunks into a small `uploads/{id}/buffer` staging prefix, coalesce when buffered bytes reach `>= 5 MiB` (or at `finalize` via `UploadPart` of the buffered tail — single final small part is explicitly permitted by S3!), OR require `tus` chunk size `>= 5 MiB` on S3 (`Tus-Max-Size` / `Upload-Defer` metadata) while buffering small final remainder cleanly! Wait: handling sub-5MiB client chunks gracefully by accumulating a tiny `< 5 MiB` tail buffer guarantees **zero breakage** for mobile clients or `512 KiB` chunk callers while keeping memory bounded (`<= 5 MiB`)!
    3. When `total_written >= 5 MiB` or single `PUT` (`<= 5 GiB`): upload directly via `UploadPart` returning `(part_number, e_tag)` stored in `upload_parts`, then `finalize_upload` issues ONE `CompleteMultipartUpload` call (~100ms, zero re-download!).
- **LocalFS Optimization:** Keep `append_local_chunk` rollback (`file.set_len(offset)` on stream abort) + `tokio::fs::rename` finalize, guarded by the distributed DB writer slot + local mutex fallback.

### Task 3: Slow-Chunk Timeout, Presigned Upload Seam & Abandoned Upload Reaper (`stream-api`, `stream-worker`)
- **Per-Chunk Idle Read Timeout (`uploads.rs`):**
  - Wrap `bounded_body_reader` with `tokio::time::timeout` per read frame (`chunk_idle_timeout_secs`, default `30s`) so dead mobile sockets cannot pin upload slots forever.
- **Abandoned Upload Reaper Task (`stream-worker` / `stream-server`):**
  - Background periodic cleanup (`upload_expiry_secs = 86400`, sweep every `15 min`): finds `videos.status = 'uploading'` where `upload_sessions.updated_at < cutoff`, calls `storage.abort_upload`, deletes partial prefixes, and transitions video to `Failed ("upload expired")`.
- **Optional Platform Presigned Direct Upload API (`POST /v1/videos` extension):**
  - Add optional `upload_strategy: "tus" | "presigned_s3"` on `CreateVideoRequest`: returns `{ video_id, upload_id, part_urls: [...] }` for S3 + `POST /v1/uploads/{upload_id}/complete` to trigger `CompleteMultipartUpload` + job enqueue—allowing high-throughput B2B platforms to upload 10 GB files with **zero ingress traffic through API pods**.

---

## 4. Verification & Success Criteria
- Mock/Local/S3-compatible (MinIO) integration test proves a 3-chunk upload invokes **0 `list_objects` loops** during `append_upload_chunk` and **0 part re-downloads** on `finalize_upload`.
- Concurrent `PATCH` / `PUT` chaos test across two simulated API `AppState` instances sharing one SQLite/Postgres DB guarantees strictly one succeeds and the second returns `409 Conflict` without file corruption.
- Sub-5 MiB chunks (e.g. `512 KiB` x 12) + `30s` idle read timeout abort + expired-session reaper tests all pass deterministically.
