# Phase 0 — Zero-Waste I/O, Direct Presigned Upload, `UploadPartCopy` & Sub-Stage Observability

**Priority:** Immediate (Fixes live latency, double bandwidth hops, and opaque `0%` progress seen in Cloudflare R2 testing)  
**Crates Touched:** `stream-core`, `stream-storage`, `stream-metadata`, `stream-api`, `stream-worker`, `web`

---

## 1. Implementation Plan (LLD & SOLID Design)

### 1.1 Streaming Read Chunk Fix (`stream-storage/src/lib.rs`)
* **Problem:** `OpenDalStorage::open_read_known_size` passes `.chunk(IO_CHUNK_SIZE)` (`64 KiB`) unconditionally to `op.reader_with(key)`, causing S3/R2 downloads to issue ~934 sequential HTTPS `GET Range` requests for a 58 MB file (~4m40s stall).
* **Design (LSP & Performance):**
  * Preserve `IO_CHUNK_SIZE` chunking **only** for `StorageBackendKind::Local` (preserving existing bounded local chunk behavior/tests).
  * For `StorageBackendKind::S3` (and future object stores), call `self.op.reader(key).await` (without `.chunk(...)`), instructing OpenDAL `StreamingReader` to issue **one single HTTPS `GET` (with optional `Range`)** and stream TLS network buffers smoothly to disk/client.
* **Edge cases:**
  * Closed range (`Some(start..=end)`) on S3/R2 must still validate `start <= end` and clamp `end` to `known_size - 1` via `validate_read_range` before calling `into_bytes_stream(read_range)`.
  * Zero-byte objects (`known_size == 0`) short-circuit cleanly before opening a stream.

### 1.2 Native Server-Side `UploadPartCopy` for `tus` Assembly (`stream-storage/src/upload.rs`)
* **Problem:** `assemble_s3_parts` downloads all staged `tus` part objects (`uploads/{id}/parts/...`) from R2/S3 back to the API node and streams them back up via `writer.write(chunk)`.
* **Design (OCP & Zero-Copy):**
  * Query `op.info().full_capability().write_can_copy_from`.
  * When `write_can_copy_from == true` AND every part satisfies object store `UploadPartCopy` minimum part size (all non-trailing staged parts >= `5 MiB` AND equal size, or <= 1 part -> single `op.copy`):
    * Use `writer.copy_from(part_key, 0..*size_bytes)` via OpenDAL `WriteGenerator::copy_from` so **0 bytes transit the API server**!
  * Fallback cleanly: if client used small `tus` chunks (e.g., `512 KiB` or `2 MiB` < `5 MiB` S3 `UploadPartCopy` floor) or unequal intermediate chunks (strictly forbidden by Cloudflare R2), fall back to `ChunkBufferWriter` with fixed `S3_MULTIPART_CHUNK_SIZE` (`8 MiB`) streaming copy.
  * **UI alignment:** Set default `tus` chunk size in `web/app.js` / `web/index.html` to `8 MiB` (`8_388_608` bytes), and display a note that `>= 8 MiB` enables zero-copy server-side assembly on R2/S3.

### 1.3 Direct Browser-to-Bucket Presigned Upload (`web/app.js` + `stream-api` + `stream-storage`)
* **Problem:** `presign_put` exists on `StorageBackend`, and `POST /v1/videos { upload_strategy: "presigned" }` exists in `uploads.rs`, yet:
  1. `web/app.js` never offers `Direct Presigned PUT` in `#upload-mode-select`.
  2. `presign_put` returns `Some(PresignedUploadTarget)` only if `self.backend == StorageBackendKind::S3` — verify it also works cleanly with `RuntimeStorageResolver` pointing to R2!
  3. **Edge case — CORS on R2/S3 bucket:** Browser XHR directly to `https://<acct>.r2.cloudflarestorage.com/...` fails if the customer hasn't configured CORS on their R2 bucket (`AllowedOrigins`, `PUT`, `ETag` exposed).
* **Design:**
  * Add `"presigned"` option in `web/index.html` (`#upload-mode-select`), auto-enabled when selected `storage_target` (`r2` / `s3`) supports presigning (`available_targets` / backend capability flag on `/v1/storage/status`).
  * In `web/app.js`: if `created.upload_method === 'presigned'`:
    1. XHR `PUT` file directly to `created.presigned_put.url` with exact `created.presigned_put.headers` (skip `Authorization` header!).
    2. On `onload` 2xx -> `POST` `created.complete_url` (`/v1/uploads/{id}/complete`) cleanly to trigger enqueue!
    3. On CORS/network error (`xhr.status === 0`) -> surface clear actionable diagnostic ("Bucket CORS must allow PUT from `<origin>`; or use Single PUT / tus proxy fallback") plus optional 1-click fallback!
  * **Security check:** `complete_upload` MUST verify `meta.size == session.total_bytes` (already present in `uploads.rs:950`) AND verify object content-type/size hasn't been tampered with before moving/copying to `raw/source.<ext>`. Optimization: if `presigned_key` copy on S3/R2 uses `op.copy(&presigned_key, &session.target_key)` (`CopyObject` single call), remember R2 limits single `CopyObject` to 5 GiB (`max_upload_bytes` default is 5 GiB — enforce explicit <= 5 GiB check or use multipart copy!).

### 1.4 Sub-Stage Worker Progress Telemetry (`stream-core`, `stream-metadata`, `stream-worker`, `stream-api`, `web`)
* **Problem:** `videos.progress_pct` stays `0%` through `stage_source` (downloading from R2), `ffprobe`, packaging, and R2 artifact upload, making active jobs look hung.
* **Design (ISP & Backward Compatibility):**
  * Add optional `pub stage_detail: Option<String>` on `VideoAsset` & `VideoResponse` (`#[serde(default)]`, DB migration `0008_video_stage_detail.sql`: `ALTER TABLE videos ADD COLUMN stage_detail TEXT;`).
  * Define canonical stage progress budget in `stream-worker`:
    * `queued` -> `0%`, `stage_detail = "queued"`
    * `downloading_source` -> `1%..10%` (throttled every 5% of `source_bytes` copied in `stage_source` using `AtomicU64` + `metadata.update_progress`)
    * `probing` -> `12%`
    * `transcoding` -> mapped linearly `15%..85%` from `FfmpegTranscoder` `0..100`
    * `packaging` -> `88%`
    * `uploading_artifacts` -> `90%..99%` (incremented across completed artifact batch files)
    * `ready` -> `100%`, `stage_detail = "ready"`
  * Update `web/app.js` `beginTranscodeTracking` & Library card pills to show e.g. `processing 42% (transcoding)` or `processing 6% (downloading_source)`.

### 1.5 Raw Source Lifecycle Default & Control (`stream-core`, `stream-storage`, `web`)
* Add runtime toggle or per-upload/profile override `delete_raw_after_ready` (persisted on `RuntimeR2Config` / upload options and exposed in UI Storage card as a checkbox `"Delete raw mezzanine source after transcode ready"`), defaulting to `false` for backward compatibility on local dev or configurable `true` for cost-sensitive R2/S3 deployments.

---

## 2. Testing Plan (Phase 0)

| Layer | Test Cases & Verification Method |
| :--- | :--- |
| **Unit (`stream-storage`)** | 1. `open_read_known_size` on `Local` preserves `IO_CHUNK_SIZE` bounded chunks; on `S3` does NOT attach 64 KiB `.chunk(...)`.<br>2. `assemble_s3_parts`: equal `>= 5 MiB` parts invoke `copy_from` path (0 bytes read through API process memory); mixed/small `< 5 MiB` parts fall back cleanly to 8 MiB uniform multipart write.<br>3. Presigned copy size guard rejects `> 5 GiB` single `CopyObject` cleanly with deterministic `Validation` error. |
| **Unit & Integration (`stream-worker` & `stream-metadata`)** | 4. SQLite migration `0008` + Postgres schema add nullable `stage_detail` cleanly on pre-existing DBs.<br>5. Worker progress state test verifies monotonic non-decreasing progress (`downloading_source -> probing -> transcoding -> packaging -> uploading_artifacts -> ready`) and confirms canceled/deleted jobs do not overwrite `Deleted` with progress updates. |
| **API Integration (`stream-api`)** | 6. Mock `StorageBackend` counting bytes read/written verifies `presigned` flow transfers **0 raw media bytes** through `stream-api` (`create -> presign -> client put to backend -> complete -> queued`).<br>7. Verify `/v1/videos/{id}` and `202 /streams/{id}/master.m3u8` JSON payloads expose `stage_detail` cleanly. |
| **Live EC2 + R2 Benchmark** | 8. Upload same 58.3 MB MP4 to EC2 + R2: measure `stage_source` download time (`<= 3s` vs previous `4m40s`), observe live `downloading_source -> transcoding -> uploading_artifacts -> ready` transitions in UI. |

---

## 3. Audit Plan (Phase 0 Gate)

* [ ] **SOLID / Coupling Audit:** Did `orchestrator.rs` stay storage-provider-agnostic (using `StorageBackend` only, zero `S3`/`R2` SDK imports)? Did `streams.rs` remain untouched by upload/staging progress logic?
* [ ] **Byte-Hop Audit:** Verify via `CountingStorage` test assertions that `presigned` uploads + S3 `copy_from` assembly perform **zero** server-memory reads/writes of the raw upload payload.
* [ ] **Edge-Case Audit:** Verify mid-download cancellation during `stage_source` aborts copy immediately, cleans `./data/tmp/<job>`, and does not leak progress writes or partial files.
* [ ] **CI Gates:** `node --check web/app.js`, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`.
