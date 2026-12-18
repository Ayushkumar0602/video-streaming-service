# 07 — Media Protocols, HTTP/TUS/Playback Protocols & Worker Plane Reliability Audit

Audited across `crates/stream-media/src/*`, `crates/stream-worker/src/*`, `crates/stream-http-core/src/{manifest,range,cache}.rs`, `crates/stream-api/src/routes/uploads.rs`, and `crates/stream-playback-api/src/routes.rs` at commit `fbd28b7`.

## 1. HLS, MPEG-DASH & CMAF Protocol Measurements (`stream-media`)

### Shaka vs. FFmpeg Fallback Parity & AES-128 Downgrade
- **Locations:** `crates/stream-media/src/packager.rs:70-75, 113-119, 285-291, 387-396, 641-673`.
- **Findings:**
  1. `ShakaPackager` rejects all encryption (`70-75`). `AutoPackager` silently routes `aes-128` to `FfmpegHlsFallbackPackager` (`387-396`), which silently disables MPEG-DASH (`has_dash: false`), switches HLS from CMAF fMP4 to legacy MPEG-TS, drops I-frame playlists, and muxes audio into every video rung.
  2. `FfmpegHlsFallbackPackager` passes `-shortest` unconditionally whenever `audio_path.is_some()` (`656-658`), silently truncating video on minor AAC priming/padding drift.
  3. In `SingleFileByteRange` mode (`700-713`), fMP4 omits `-hls_fmp4_init_filename`, and encrypted byte-range MPEG-TS risks AVPlayer/Safari CBC IV boundary failures without explicit per-segment IVs.

### Master Playlist RFC 8216 & Apple HLS Authoring Compliance (`packager.rs:993-1030`)
- Emits only `BANDWIDTH`, `RESOLUTION`, and `CODECS` (`1023-1026`).
- **Missing `AVERAGE-BANDWIDTH`** (RFC 8216 §4.3.4.2 recommended; Apple HLS Spec required) and **missing `FRAME-RATE`** (`track.fps` is already available on `EncodedTrack`).
- **Inaccurate `BANDWIDTH`:** Populated from configured `maxrate_kbps` (`transcoder.rs:1144`) instead of measured peak segment bitrate + container overhead (VBV bursts + mux overhead routinely exceed `maxrate_kbps` by 10–25%, failing `mediastreamvalidator`).
- **Hardcoded audio codec:** `mp4a.40.2` (`1013`) is never probed from the actual audio track (breaks on remuxed HE-AAC `mp4a.40.5`).
- **Missing `#EXT-X-I-FRAME-STREAM-INF`** in FFmpeg fallback (`998-1029`).

### Broken `LiveSlidingWindow` (`packager.rs:508-512, 663-676`)
- FFmpeg fallback maps `LiveSlidingWindow` to `-hls_playlist_type event` with **no** `-hls_list_size` (`665`)—an append-only event playlist, not a sliding window.
- Shaka sets `--hls_playlist_type LIVE` with no `--time_shift_buffer_depth` or `--preserved_segments_outside_live_window` (`508-512`).

### Distributed GOP Chunking A/V Drift & Orphan Leaks
- **Locations:** `splitter.rs:126-153`, `transcoder.rs:323-328, 1878-1881, 2202-2251`, `control_client.rs:1828-1940, 2120-2135`.
- **Cumulative A/V drift:** `build_gop_split_args_with_reset(..., false)` preserves original timestamps in `chunk_XXXX.mkv`, then each chunk applies `setpts=PTS-STARTPTS` **plus** `-fps_mode cfr -r <fps>` (`1878-1881`). Because GOP cuts rarely land on exact integer frame multiples (especially NTSC `30000/1001` or VFR), per-chunk PTS reset + CFR rounding introduces ±0.5–1 frame drift *per chunk* (60 chunks → 1–2s A/V desync against single-pass `audio.m4a`).
- **Missing `fps=` on HW scale path (`transcoder.rs:2202-2221` vs `2223-2227`):** `build_filter_complex` omits `fps=` when `use_hw_scale == true` even if `plan.max_fps.is_some()`.
- **No sibling cancellation & `tmp_chunks/` leaks:** Permanent chunk failure (`control_client.rs:1880, 1931-1938`) never cancels pending/leased sibling chunks, and `cleanup_partial_uploads` for `Stitch` (`2120-2135`) only deletes `cmaf_prefix`, leaving `tmp_chunks/` orphaned on stitch failure or cancellation.

## 2. HTTP, TUS, Range, MPD/WebVTT & Singleflight Cache Protocols

### TUS & Presigned/Multipart Upload State Machine (`stream-api/src/routes/uploads.rs`)
- **P0 — Multipart Size-Mismatch `409` Permanent Wedge (`uploads.rs:1545-1603`):** On `final_meta.size != session.total_bytes` (`1597-1603`), `complete_upload` returns `409 Conflict` **without** deleting `session.target_key`, wedging all subsequent completion retries on the existing-object check at `1545`.
- **P0 — Quota & `max_upload_bytes` Bypasses (`uploads.rs:335-338, 477, 1312-1398`):** `presign_upload_parts` leaves `part_len` optional and never validates total `part_sizes` against `session.total_bytes` or `max_upload_bytes`; single-PUT `presign_put` (`477`) does not sign `Content-Length`; non-TUS `POST /v1/videos` without `size_bytes` (`335-338`) initializes `total_bytes = 0`, bypassing initial quota reservation until `put_upload` has streamed up to `max_upload_bytes`.
- **P1 — Client-Controlled Progress Mutation (`uploads.rs:1203-1261`):** `POST /v1/uploads/{id}/progress` persists caller-supplied `req.received_bytes` (unclamped when `total_bytes == 0`), allowing clients to forge session progress state.

### RFC 9110 Byte-Range & Playback Responses (`range.rs`, `stream-playback-api/src/routes.rs`)
- **Multi-range rejected with `416` (`range.rs:34-44, 67-69`):** Satisfiable multi-range headers (`bytes=0-10, 20-30`) return `416` instead of serving `multipart/byteranges` or ignoring `Range` (`200 OK`).
- **Malformed & inverted ranges (`range.rs:34-44`, `stream-playback-api/src/routes.rs:657-661`):** Inverted ranges (`10-5`) return `416` and malformed ranges return `400` instead of ignoring `Range` and returning `200 OK` per RFC 9110 §14.2.
- **`If-Range` HTTP-date unsupported (`stream-playback-api/src/routes.rs:617-624`):** Only ETag matching is evaluated.
- **Playback cookie fallback & `Vary` (`stream-playback-api/src/routes.rs:795-822, 1949-1955`):** Stale or wrong-video `stream_pb` cookie hard-fails `401` before checking valid `?token=` or `Authorization`; `/abr-config` lacks `Vary: Authorization, Cookie`.

### DASH MPD & WebVTT Rewriting (`stream-http-core/src/manifest.rs`)
- **RFC 3986 §5.2.2 `<BaseURL>` query bug (`manifest.rs:438-445, 494-513`):** `propagate_playback_token_to_mpd` sets `skip_root_dir_base_url = false`, appending `?token=...` to directory `<BaseURL>cmaf/</BaseURL>`. Per RFC 3986, query strings on a base URI are discarded when resolving relative segment references.
- **WebVTT cue IDs / `STYLE` / `REGION` corruption (`manifest.rs:381-434`):** `rewrite_storyboard_vtt_with_map` treats non-timestamp, non-blank lines (including cue identifiers and `STYLE`/`REGION` bodies) as thumbnail URIs and rewrites them.
- **Silent fail-open on MPD XML parse error (`manifest.rs:520`):** Returns raw un-rewritten MPD on XML error instead of surfacing an error.

### Singleflight Manifest Cache Race (`stream-http-core/src/cache.rs:228-248`)
- **P0 — `ManifestInflightGuard` Double-Remove Race:** `finish()` removes `&self.key` from `self.map`, and `Drop::drop` unconditionally removes `&self.key` **again**. If a new concurrent leader inserts `&self.key` between `finish()` and `drop()`, `Drop` evicts the new leader's entry, breaking singleflight coalescing. Additionally, `inflight` is unbounded, and `invalidate_video`/`invalidate_all` does not taint active in-flight loads (stale data repopulates the cache immediately after invalidation).

## 3. Worker Plane Reliability & Split-Brain Risks (`stream-worker`)

- **P0 — Lease-Loss Split-Brain & Cross-Worker Artifact Deletion (`media_runner.rs:2524-2567, 2661-2689`, `control_client.rs:1899-1938, 2071-2173`):**
  - `RunnerHeartbeatGuard` (`2661-2689`) never self-fences against local `last_renewed_at + lease_secs` on `Unauthorized` or prolonged network/5xx errors.
  - When heartbeat cancels on `Conflict` (`2674-2683`), `handle_runner_failure` (`2538-2544`) still invokes `cleanup_partial_uploads` and `cancel_job`.
  - `DirectSqlWorkerClient::cleanup_partial_uploads` (`control_client.rs:2089`) only checks `video.status == Ready`—not lease ownership—allowing a zombie worker to wipe a replacement worker's live `cmaf/` and `tmp_chunks/` objects.
  - `DirectSqlWorkerClient::fail` (`control_client.rs:1899-1938`) swallows `queue.fail_with_options` lease-conflict errors and still deletes published artifacts and marks the video `Failed`.
- **P0 — Non-Idempotent `claim_next` Retries (`http_control_client.rs:344-388, 552-568`):** Retrying `POST /jobs/claim` on 5xx/transport timeout after server commit claims a second job while leaking the first until lease expiry.
- **P0 — `HttpObjectTransfer` 600s Total Timeout & Zero Retries (`control_client.rs:188, 216-225, 358-523`):** Hardcoded 600s wall-clock timeout kills large (up to 64 GiB) downloads/uploads; zero retries on transient S3 503/SlowDown or TCP resets.
- **P1 — `disk.rs` Stale Staging Deletion Bug (`disk.rs:35-68`, `orchestrator.rs:361-364`):** Checks only the parent job directory's `mtime` (not recursive file `mtime`s), risking deletion of active staging directories during long encodes on shared volumes when `older_than = 60s`.
- **P1 — `MaintenanceCoordinator` & `OutboxDispatcher` (`maintenance.rs:242-359`, `orchestrator.rs:452-503`, `webhook.rs:267-279`, `outbox.rs:199-253`):** `wake_deletions`/`wake_outbox` bypass leader election; slow S3 scans serialize behind one tick and starve zombie-lease sweeps; `orchestrator.rs` contends on the same `MAINTENANCE_LEADER_LOCK_ID`; `HttpWebhookNotifier::deliver_once` discards the `retryable` boolean (`278`), retrying permanent 4xx webhooks 8 times.
