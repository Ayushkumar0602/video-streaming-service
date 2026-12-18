# 08 — Cost-Effectiveness Audit (Compute, CDN Egress, Storage & Cloud APIs)

For a production multi-tenant video streaming service, **CDN egress typically accounts for 60–80% of total TCO**, followed by transcode compute, object storage, and cloud API/KMS charges. Audited at commit `fbd28b7` across `stream-media`, `stream-worker`, and `stream-storage`.

## 1. Cost-Driver Summary Matrix

| Cost Vector | Code Location | Estimated Waste | Root Cause |
| --- | --- | --- | --- |
| **CDN Egress (HW & x264 Encoder Calibration)** | `stream-media/src/transcoder.rs:1618, 2263-2348` | **+20% to +50% egress** (2–4× on low-motion VAAPI/VT) | Raw x264 CRF passed to NVENC `-cq` (`p2`); VAAPI/VideoToolbox fixed target bitrates (`0.75–0.80 × maxrate`); x264 defaults to `veryfast`. |
| **CDN Egress & Storage (N× Audio Duplication)** | `stream-media/src/packager.rs:641-649` | **+15–20% egress** on 360p/480p; N× audio storage | `FfmpegHlsFallbackPackager` muxes `audio.m4a` into every video rung instead of a single demuxed `a_default/` track. |
| **Worker Compute (`remux_if_compatible` Dead on ABR)** | `stream-media/src/transcoder.rs:1018-1035`, `media_runner.rs:1143-1145` | **50–60% wasted encode CPU/GPU** on compatible H.264/AAC inputs | Gated on `plan.rungs.len() == 1`; never remuxes the top rung of a multi-rung ABR ladder. |
| **Worker Compute (Uncached Capability & `ffprobe` Spawns)** | `transcoder.rs:117-196`, `packager.rs:333-353`, `probe.rs:163-362` | **4–10 extra subprocess spawns per job** | `resolve_encoder`, `resolve_hw_scale`, and `is_shaka_available` spawn test processes on every job (no `OnceLock`); `ffprobe` runs 4–5 times on the same file. |
| **Worker Ephemeral Disk (4×–5.5× Amplification)** | `transcoder.rs:268-521`, `disk.rs:12-16` | **2×–2.5× excess NVMe/EBS provisioning** (or `ENOSPC` retries) | Keeps raw source, `src/chunk_*.mkv`, encoded chunks, concatenated MP4s, and `cmaf/` simultaneously; `disk.rs` budgets only `3×`. |
| **Object Storage Leaks (Orphan `tmp_chunks/` & Multiparts)** | `control_client.rs:1828-1940, 2120-2135`, `deletion.rs:244-272`, `uploads.rs:477, 1312-1398` | **Unbounded permanent storage accrual** | Failed chunk jobs don't cancel siblings; `Stitch` failure/cancel leaks `tmp_chunks/`; `deletion.rs` skips S3 multipart abort if session lookup fails; presigned uploads bypass `Content-Length` / `max_upload_bytes`. |
| **KMS & Storage API Call Amplification** | `stream-storage/src/cluster.rs:623-727, 925-950`, `cipher.rs:323-345`, `kms.rs:350`, `lib.rs:447, 821, 875` | **3×–20× excess KMS `Decrypt` & S3 `LIST`/`HEAD` calls** | Eager all-tenant KMS decrypts on every pod startup/sync; cold DEK cache after `encrypt`; double `LIST` on delete; `HEAD` before every `GET`; single-object deletes in staging GC. |

## 2. Detailed Technical Analysis & Remediations

### 1. Calibrate Encoder Quality Settings for VOD Egress Efficiency (`transcoder.rs:2263-2348`)
- **NVENC (`2286-2308`):** Passing x264 `crf` directly to `-cq` with `p2` and no `-temporal-aq 1` inflates bitrates by 20–50% at equivalent VMAF, saturating `maxrate`.
  - **Fix:** Map x264 CRF to NVENC CQ with a calibrated offset (typically `cq = (crf + 4).min(32)`), default VOD preset to `p4`/`p5` with `-rc vbr -spatial-aq 1 -temporal-aq 1 -rc-lookahead 20`.
- **QSV (`2309-2321`):** Add `-look_ahead 1 -look_ahead_depth 40` and calibrate `-global_quality` independently from x264 CRF.
- **VAAPI (`2322-2334`) & VideoToolbox (`2273-2285`):** Both currently use fixed target bitrates (`0.75×` and `0.80× maxrate_kbps`), wasting 2–4× CDN egress on static/talking-head content.
  - **Fix:** Switch VAAPI to ICQ/CQP capped by `maxrate`/`bufsize` where supported, and VideoToolbox to `-q:v` quality-targeted VBR with `-maxrate` (and remove silent `-allow_sw 1` fallback unless explicitly opted in).
- **libx264 (`1618, 2335-2346`):** Defaulting VOD to `-preset veryfast` trades 15–30% permanent CDN egress for a one-time CPU saving.
  - **Fix:** Default VOD to `faster` or `medium` (keep `veryfast` only for low-latency/live presets).

### 2. Enable Top-Rung Remux on Multi-Rung Ladders (`transcoder.rs:1018-1035`)
- Currently `remux_if_compatible` only triggers when `plan.rungs.len() == 1`.
- **Fix:** Evaluate remux eligibility *per top rung* when source codec (`h264`), pixel format (`yuv420p`), resolution, bitrate, and max GOP (`probe_max_gop_secs`, not just 60s mean) match the top ABR rung. Copy the top rung (`-c:v copy`) while transcoding only the lower rungs—cutting total encode compute by **40–60%**.

### 3. Eliminate N× Audio Duplication in FFmpeg Fallback (`packager.rs:641-649`)
- When `FfmpegHlsFallbackPackager` runs (e.g., AES-128 HLS), package `audio.m4a` once into `a_default/` and reference it via `#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio"` from every video variant playlist instead of muxing audio into every video rung.

### 4. Cut Local Ephemeral Disk Footprint from 5× to ~2.5× (`transcoder.rs:268-521`, `disk.rs:12-16`)
- Delete each `src/chunk_XXXX.mkv` immediately after its chunk transcode finishes (instead of holding all raw split chunks until job completion).
- Stream-upload packaged `cmaf/` files as rungs finish or delete concatenated `video_*.mp4` immediately after packaging.
- Update `disk.rs:12-16` to budget `4.5×`–`5×` until eager chunk cleanup is shipped so workers never waste compute only to fail on `ENOSPC`.

### 5. Eliminate S3/R2 Storage & API Cost Leaks
- **Orphan `tmp_chunks/` reaper (`maintenance.rs`, `control_client.rs:1862-1940, 2120-2135`):** Cancel pending/leased sibling chunks when any chunk permanently fails, delete `tmp_chunks/` on `Stitch` failure/cancel, and run a periodic orphan `tmp_chunks/` prefix sweep in `MaintenanceCoordinator` (plus recommend an S3/R2 Lifecycle Expiration Rule on `videos/*/tmp_chunks/` after 24–48h as a zero-code safety net).
- **Multipart upload abort resilience (`deletion.rs:244-272`):** If `get_upload_session` returns `NotFound`, still list and abort in-flight multipart uploads for the video's `raw/` prefix (plus recommend an S3/R2 `AbortIncompleteMultipartUpload` lifecycle rule at 1–3 days).
- **Reduce `LIST`/`HEAD`/KMS API calls (`stream-storage`):**
  - Warm `EnvelopeSecretCipher::dek_cache` during `encrypt()` (`cipher.rs:323-345`), remove duplicate `dek_cache` from `AwsKmsHttpWrapper` (`kms.rs:350`), and add single-flight coalescing on DEK cache miss.
  - Convert `ClusterStorageResolver` to lazy bounded LRU so pods only decrypt profiles they actually serve.
  - Add single-key `delete_object` for `probe_storage_roundtrip` and `probe_storage_playback_cors` (avoiding `LIST + DELETE`), batch deletes in `cleanup_stale_staging_excluding` (`lib.rs:875`), and eliminate double recursive `LIST` in `delete_prefix_reclaimed_bytes` (`lib.rs:821-839`).
- **Cache capability probes & consolidate `ffprobe` (`transcoder.rs:117-196`, `packager.rs:333-353`, `probe.rs:163-362`):** Cache encoder/filter/Shaka probe results in `OnceLock` and extract format, streams, HDR metadata, H.264 profile/level, and timings in a single `ffprobe -show_format -show_streams -of json` invocation.
