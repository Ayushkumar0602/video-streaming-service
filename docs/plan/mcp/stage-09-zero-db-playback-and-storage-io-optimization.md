# Stage 09: Zero-DB Hot-Path Playback, Single-HEAD Storage Reads & CDN Signing Offload

> **Goal:** Eliminate database queries and redundant `HEAD` (`stat`) storage calls on every video segment/range request, bound manifest memory reads, and provide a pluggable CDN signed-URL / signed-cookie seam so high-volume video traffic offloads directly to edge caches without taxing origin pods.

**Addresses Audit Flaws:** Flow D (`ensure_video_ready` DB query per segment, double `stat()` in `open_read`, unbounded `read_storage_utf8`, no CDN edge URL signing).  
**Excluded:** `web/` demo client (to be deprecated after testing).

---

## 1. Architecture & SOLID Design

```
Client / CDN Origin Pull
   │ GET /streams/{id}/v_720p/media.mp4 (Range: bytes=...)
   ▼
stream-api (streams.rs)
   ├─► ReadyVideoCache (stream-core DIP port)
   │      ├── Hit (status=Ready, manifest_mode=Vod, tenant_id): 0 DB queries!
   │      └── Miss ──► MetadataStore::get_video(id) ──► Populate cache if Ready+Vod
   ├─► StorageBackend::stat_and_open_read (or open_read_known_size)
   │      └── Single storage stat/meta lookup + Range stream (1 S3 op instead of 3!)
   └─► Optional EdgeUrlSigner (stream-core DIP port)
          └── Rewrites direct/CDN URLs or issues 302 signed edge redirect when configured
```

### SOLID Mapping
- **DIP (`stream-core`):** Define `ReadyStatusCache` (`ReadyVideoSummary { tenant_id, manifest_mode, has_dash }`, `get`, `put`, `invalidate`) and `EdgeUrlSigner` (`sign_stream_url`, `NoopEdgeUrlSigner`) traits in `stream-core::ports`.
- **SRP (`stream-storage`):** Separate metadata probing (`stat`) from bounded range streaming (`open_read_with_size`) so callers who just ran `stat` never pay for a redundant second `stat` inside `open_read`.
- **OCP:** CloudFront/Cloudflare/S3 presigned redirect strategies plug into `EdgeUrlSigner` without altering `streams.rs` delivery logic.

---

## 2. Detailed Component Changes

### Task 1: `ReadyStatusCache`, `EdgeUrlSigner` & `open_read_known_size` (`stream-core`)
- **Files:** `crates/stream-core/src/{ports.rs,config.rs,lib.rs}`
- **Changes:**
  1. Add `ReadyVideoSummary { pub tenant_id: Option<String>, pub manifest_mode: ManifestMode, pub has_dash: bool }` and `pub trait ReadyStatusCache: Send + Sync` (`get`, `put`, `invalidate`) + `NoopReadyStatusCache`.
  2. Add `pub trait EdgeUrlSigner: Send + Sync` (`async fn sign_url(&self, raw_url: &str, expires_in_secs: u64) -> CoreResult<String>`) + `NoopEdgeUrlSigner`.
  3. Extend `StorageBackend` trait (`crates/stream-core/src/ports.rs`) with a defaulted method so mocks remain valid:
     ```rust
     async fn open_read_known_size(
         &self,
         key: &str,
         known_size: u64,
         range: Option<RangeInclusive<u64>>,
     ) -> CoreResult<ByteStream>
     ```
     Default delegates to `self.open_read(key, range)`.

### Task 2: Single-Stat `open_read_known_size` (`stream-storage`)
- **Files:** `crates/stream-storage/src/lib.rs`, `crates/stream-storage/tests/storage_integration.rs`
- **Changes:**
  - Extract shared pure range-bounds validation helper `validate_read_range(key: &str, size: u64, range: Option<RangeInclusive<u64>>) -> CoreResult<Option<Range<u64>>>` returning `None` when `size == 0` and full read requested.
  - `OpenDalStorage::open_read` calls `stat(key)` once and delegates to `open_read_known_size`.
  - `OpenDalStorage::open_read_known_size` validates bounds against `known_size` and opens `op.reader_with(key)` **without calling `self.stat(key)` again**.
- **Edge Cases:**
  - `known_size == 0` with `Some(0..=0)` returns explicit `CoreError::Validation` immediately (0 S3 calls).
  - `end == u64::MAX` overflow check preserved via `end.checked_add(1)`.
  - Stale `known_size` (e.g., manual external file replacement on disk): if OpenDAL returns `Unexpected`/`NotFound` on range read, map cleanly via `map_opendal_err`.

### Task 3: Zero-DB Hot Delivery, Bounded Manifest Reads & Cache Invalidation (`stream-api`, `stream-server`)
- **Files:** `crates/stream-api/src/{cache.rs,state.rs,routes/streams.rs,routes/videos.rs}`, `crates/stream-server/src/lib.rs`, `crates/stream-api/tests/stream_delivery_tests.rs`
- **Changes:**
  1. Implement `BoundedReadyStatusCache` (`stream-api/src/cache.rs`) using bounded FIFO/LRU eviction (`max_entries = 10_000`) + TTL (`ttl = 300s`, keeping memory `< 2 MiB`).
     - **Critical rule:** Only cache **`VideoStatus::Ready` AND `ManifestMode::Vod`**. Never negative-cache `Processing`, `Queued`, `Failed`, `Deleted`, or `LiveSlidingWindow` so status polls (`202 -> 200`) and live updates stay instantaneous.
  2. Wire `ready_cache: Arc<dyn ReadyStatusCache>` into `AppState` and `stream-server`.
  3. Update `ensure_video_ready` in `streams.rs`:
     - Fast path: `if let Some(summary) = state.ready_cache.get(id)` -> return immediately without DB hit!
     - Miss path: `state.metadata.get_video(id).await?`; if `Ready` && `Vod`, populate `state.ready_cache.put(id, ...)`.
     - Update `DELETE /v1/videos/{id}` (`videos.rs`) to call **both** `state.ready_cache.invalidate(&id)` and `state.manifest_cache.invalidate_video(&id)` *before* deleting storage artifacts (eliminates race window where a new request hits stale ready cache mid-delete!).
  4. In `get_stream_artifact` (`streams.rs`), replace `state.storage.open_read(&storage_key, Some(start..=end))` with `state.storage.open_read_known_size(&storage_key, meta.size, Some(start..=end))`.
  5. Bound `read_storage_utf8` with `MAX_MANIFEST_BYTES = 16 * 1024 * 1024` (returning `413 Payload Too Large` / `CoreError::Storage` if corrupted/oversized instead of OOM).
  6. Optional `302/307` CDN redirect config (`delivery.redirect_segments_to_public_url: bool`, default `false`): when `public_base_url` + `EdgeUrlSigner` are configured, optionally `307` redirect binary `.m4s`/`.mp4` requests straight to edge CDN URLs.

---

## 3. Verification & Success Criteria
- Counting mock storage test proves serving `N = 10` HTTP `206` byte ranges on a Ready VOD video triggers **at most 1 DB read** (`ensure_video_ready` cached) and **1 `stat` per range request** (down from 2 `stat`s + 1 DB read per request).
- Deleting a cached Ready VOD video immediately returns `404 Not Found` on subsequent `/streams/{id}/...` requests (`ready_cache` + `manifest_cache` both invalidated).
- Corrupt oversized manifest > 16 MiB fails gracefully without exhausting pod memory.
- All existing workspace tests (`cargo test --workspace` + `clippy`) pass cleanly.
