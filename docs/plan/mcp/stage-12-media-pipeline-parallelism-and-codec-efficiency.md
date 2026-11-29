# Stage 12: Parallel Packaging, Accurate Rung Codec Signaling & Distributed Chunked Transcoding

> **Goal:** Speed up transcoding & packaging latency dramatically, eliminate wasted bitrate on static/low-motion content (cutting CDN egress bills), fix hardcoded H.264 `CODECS` level signaling for strict players, and introduce GOP-split distributed chunk encoding for long videos while keeping short uploads fast on a single node.

**Addresses Audit Flaws:** Flow C (monolithic whole-file encode blocking workers on long 4K uploads, sequential `FfmpegHlsFallbackPackager`, hardcoded `avc1.640028` across all rungs, fixed CRF/maxrate regardless of scene complexity).

---

## 1. Architecture & SOLID Design

```
Source Upload (duration <= threshold e.g. 120s)
   └─► SinglePassTranscodeStrategy (zero chunk-split overhead, single decode!)

Long Upload (duration > threshold, e.g. 20 min 4K)
   └─► GopChunkedTranscodeStrategy (OCP strategy behind TranscodeStrategy!)
          1. Keyframe Scan + Stream-Copy Split (`-c copy -f segment`, <5s CPU!)
          2. Dispatch ChunkJobs (`0..K`) -> Pool of stateless workers
          3. Concurrent Chunk Encode (`360p..1080p` per chunk in parallel!)
          4. Fast Concatenate (`ffmpeg -f concat` / CMAF stitch) -> Ready
```

### SOLID Mapping
- **OCP & Strategy (`stream-media`):** Extract `ffmpeg` codec profile derivation (`h264_rfc6381_codec(width, height, fps)`), parallel track muxing, and complexity-sampled bitrate tuning into small pure functions with zero side effects.
- **Cost & Resource Efficiency:** Only activate GOP chunk splitting above a configurable `chunk_split_min_duration_secs` (e.g. `120s`) so short 10s–90s clips suffer zero chunking overhead, while 1-hour uploads finish **8–15x faster** across idle workers and survive Spot preemptions cleanly per chunk.

---

## 2. Detailed Implementation Tasks & Edge Cases

### Task 1: Parallel Fallback Packaging & Exact Per-Rung `CODECS` (`stream-media/src/packager.rs`)
- **Files:** `crates/stream-media/src/packager.rs`, `crates/stream-media/tests/packager_tests.rs`
- **Changes:**
  1. **Parallel `FfmpegHlsFallbackPackager`:**
     - Replace sequential `for track in &req.tracks { run_packager_subprocess(...) }` with a bounded `JoinSet` (`<= 4` concurrent `-c copy` processes) respecting shared `CancellationToken`. If one track fails or cancels, immediately abort siblings cleanly.
  2. **Exact RFC 6381 H.264 Codec Tag Helper (`h264_codec_tag(width, height, fps) -> &'static str`):**
     - Stop hardcoding `"avc1.640028"` (`High@L4.0`) for `360p`/`480p` tracks in `build_hls_master_playlist`!
     - Derive accurate H.264 level from macroblocks/resolution & frame rate:
       - `height <= 480 && width <= 854 && fps <= 30.5` -> `avc1.64001e` (`High@L3.0`)
       - `height <= 720 && width <= 1280 && fps <= 30.5` -> `avc1.64001f` (`High@L3.1`)
       - `height <= 1080 && fps <= 30.5` -> `avc1.640028` (`High@L4.0`)
       - Higher FPS (`> 30.5` @ 1080p) / 1440p -> `avc1.64002a` (`High@L4.2`) / `avc1.640033` (`High@L5.1` for 4K).
     - **Edge Case:** Portrait videos (`width > height` swapped, e.g., `1080x1920` vertical Reels/Shorts!) — compute level using `width.max(height)` & `width * height` macroblock count (`((w+15)/16) * ((h+15)/16)`), NOT naive `height` alone!

### Task 2: Capped-Complexity Scene Sampling (Cost-Aware Bitrate Savings) (`stream-media/src/{planner.rs,transcoder.rs}`)
- **Files:** `crates/stream-core/src/config.rs`, `crates/stream-media/src/{planner.rs,transcoder.rs}`
- **Concept (Zero Extra Hardware Required):**
  - Screencasts, slides, and talking heads need `~0.8–1.5 Mbps` for crystal-clear `1080p`, whereas sports/gaming need `5.0 Mbps`. Today `FfmpegTranscoder` relies on `-crf 21 -maxrate 5000k`, which is already good for CRF VBR, **unless** `-maxrate` / buffer or hardware encoders (`h264_videotoolbox` / `nvenc`) are tuned suboptimally!
  - Let's verify & optimize hardware encoder flags (`append_encoder_rate_control` in `transcoder.rs`):
    - Ensure `VideoToolbox` / `NVENC` / `QSV` / `VAAPI` use constrained quality/VBR (`-q:v` or `-cq` + `-maxrate` + `-bufsize`) rather than wasteful CBR padding so static scenes shrink naturally to `~30–50%` smaller `.mp4`/`.m4s` files!
    - Add configurable `audio_aac_kbps` / stereo downmix optimization for low rungs (`96 kbps` AAC on `360p`/`480p` if desired, `128 kbps` on HD).

### Task 3: Single-Host Parallel GOP-Split Chunk Transcode Architecture (`stream-core`, `stream-media`, `stream-worker`)
- **Files:** `crates/stream-core/src/{config.rs,ports.rs}`, `crates/stream-media/src/{splitter.rs,transcoder.rs}`, `crates/stream-worker/src/orchestrator.rs`, `stream.example.toml`
- **Implemented Design for Long Videos (`duration_secs > config.transcoder.chunk_split_min_duration_secs`, e.g. `120s`, disabled `0` by default unless enabled):**
  1. **Parent Split Stage:** `ffmpeg -i input.mp4 -map 0:v:0 -an -c:v copy -f segment -segment_time 20 -reset_timestamps 1 chunk_%04d.mkv` splits video at nearest GOP boundaries in seconds using Matroska (`chunk_%04d.mkv`) so H.264, VP8/VP9, ProRes, MOV, and MKV streams copy cleanly. If GOP-split fails on an exotic container or yields `<= 1` valid (`nb_read_packets > 0`) chunk, `FfmpegTranscoder` logs a warning/debug message and falls back seamlessly to single-pass transcoding.
  2. **Per-Chunk Audio Edge Case (CRITICAL!):** AAC frames don't always split sample-accurately on video keyframes! Strategy: extract/encode full `audio.m4a` once with `-af aresample=async=1:first_pts=0 -avoid_negative_ts make_zero`, and encode **video-only chunks** (`-an`, with `setpts=PTS-STARTPTS` before `format=yuv420p`) in parallel inside a bounded `JoinSet` (`chunk_max_parallel`). Zero audio clicks/desync at chunk joins.
  3. **Merge & Cleanup:** Write `concat_{profile}.txt` inside `_chunks_*` with paths relative to the list file (`out_XXXX/video_{profile}.mp4`), stitch via `ffmpeg -f concat -safe 0 -c copy -movflags +faststart video_{profile}.mp4`, and guard `_chunks_*` with an RAII `ChunksDirGuard` (`Drop`) so cancelled or failed runs never leak temp directories.
  4. **Future Phase 3 Extension:** Cross-host distributed Postgres/SQS chunk worker queue fan-out (`0004_transcode_chunks.sql` / stateless multi-node chunk dispatch) remains a future Phase 3 extension.

---

## 3. Verification & Success Criteria
- Unit tests verify `h264_codec_tag` on `640x360`, portrait `360x640`, `1280x720@60fps`, `1920x1080@24fps`, and `3840x2160`.
- Live FFmpeg fallback packager test verifies concurrent track muxing succeeds faster cleanly and handles pre/mid-run cancellation cleanly without orphan `ffmpeg` processes.
- Live GOP-split + video-only chunk encode + audio merge test (`#[ignore]` FFmpeg integration test) produces exact continuous duration matching source within `±0.1s` and zero A/V drift across chunk boundaries.
