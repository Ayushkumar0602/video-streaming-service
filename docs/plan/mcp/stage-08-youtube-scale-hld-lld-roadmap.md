# Stage 8: YouTube-Grade UX Overhaul, Optimistic High-Start ABR & Future-Scale HLD/LLD Roadmap

> **Purpose:** Diagnose the architectural, playback, and UX bottlenecks identified in the current MVP (`feat/mvp`), define immediate **LLD optimizations** (Part A, implemented cleanly without over-engineering), and lay out the **High-Level Design (HLD) Evolution Blueprint** (Part B) for scaling from single/dual-node deployments to YouTube-grade multi-region streaming while maximizing developer and infrastructure efficiency.

---

## 1. Root-Cause Audit of Current System Flaws

| Area | Current Behavior in Codebase | Production / UX Impact |
| :--- | :--- | :--- |
| **ABR Startup** (`web/app.js`) | `hls.js` had `testBandwidth: true` + `startLevel: -1`, which forces Segment 0 (`level 0 = 360p`) to act as a bandwidth probe regardless of `abrEwmaDefaultEstimate`. | Every stream starts blurry for the first segment (`2–6s`) even on Gigabit fiber / localhost, then pops up to `1080p`. |
| **Dashboard Layout** (`web/index.html`, `styles.css`) | Single giant page stacking Monitor, Uploader, Library (6 buttons/card), Player, Telemetry, HTTP Probe Grid (missing `min-width: 0`), and Logs simultaneously. | Grid cells overlap/clip (`.counts-grid`, `.probe-headers-grid`, `.field-inline` `min-width: 150px`); developer probe widgets crowd the video player. |
| **Segment Granularity & Object Count** (`stream-core/config.rs`, `stream-media/packager.rs`) | `segment_duration_secs = 6` with separate `.m4s` files per segment (`keyframe_interval_secs = 2`). | `6s` Segment 0 is `~2.5–3.7 MB` at 1080p (slow TTFF on mobile) and forces `6s` ABR wait intervals; creates `~7,200` S3 objects per 1h 4-rung video. |
| **Hot Path & Compression** (`stream-api/routes/mod.rs`, `streams.rs`) | No gzip/brotli compression on text manifests/JSON; manifest `?profiles=` filtering re-reads storage and parses text on every request. | Extra RTT payload on long VOD `.m3u8`/`.mpd` playlists and `/v1/videos` responses; avoidable disk/S3 reads on hot manifests. |
| **Monolithic Worker Transcode** (`stream-media/transcoder.rs`) | Single `ffmpeg` process decodes and encodes all rungs sequentially inside one worker slot (`max_concurrent_jobs = 2`). | Long 4K uploads monopolize workers for 20–40 min; spot preemption loses all progress; `1080p` isn't available until every rung finishes. |
| **Shared SQLite Control + Queue** (`stream-metadata`, `stream-queue`) | `data/stream.db` (`max_connections: 16`, single writer lock) stores catalog metadata, tus state, and job leases in one local DB. | Blocks horizontal multi-pod API + worker autoscaling across AZs/regions. |
| **QoE Observability** (`web/app.js`, `stream-api`) | Logs live only in browser memory + bounded in-memory `RingDiagnosticsLogStore` (lost on pod restart). | No aggregate Time-To-First-Frame (TTFF), rebuffer ratio, p95 ABR bitrate, or ISP/CDN error rates across users. |

---

## 2. Part A — Immediate Optimizations (Today's LLD, Dev & Compute Efficient)

### A1. Clean Tabbed YouTube Studio + Watch Workspace (Zero Overlaps)
- **CSS Grid Hardening:** Every grid/flex track uses `minmax(0, 1fr)`, `min-width: 0`, and `overflow-wrap: anywhere` so long URLs, MIME types, and headers never bleed across columns.
- **Workspace Tabs with Persistent State:**
  - **Watch & Queue:** Distraction-free 16:9 stage (plus Theater Mode toggle), top-right auto-fading quality HUD, toggleable **Stats for Nerds** floating card, 1-click quality pill strip (`Auto (1080p)` + sorted rungs), compact YouTube-style **Up Next / Ready Queue** sidebar, and live ABR switch feed.
  - **Upload & Library:** Pipeline health tiles (`auto-fit` responsive grid), clean `tus` / `PUT` upload card, and tidy Library cards (Play, Copy Watch Link, Delete).
  - **ABR & HTTP Lab:** `?profiles=` filter tester, non-overlapping `206`/`304` Range Probe Console, and full categorized Diagnostics Log (`All`, `ABR`, `Network`, `Server`, `Errors`) + `Export JSON`.
- Keeps all DOM panels mounted (CSS hidden vs unmounted) so upload polling, live transcodes, and ABR telemetry never interrupt when switching views.

### A2. Optimistic High-Start & Immediate Bottleneck ABR (`PlaybackAbrStrategy`)
1. **Disable `testBandwidth` (`false`) & Control First Load (`autoStartLoad: false`):**
   - Never force Fragment 0 onto `360p` solely to probe speed.
2. **Device + Network + History Resolver (`resolveOptimisticStartLevel`):**
   - **Device Cap:** Compute display pixel budget using `Math.max(720, clientHeight * Math.min(devicePixelRatio, 2))` on desktop/tablet (`>= 640px` wide) or proportional mobile cap (`>= 480px`) so small portrait phones don't waste bandwidth decoding unseen pixels.
   - **Connection & History Hints:** Inspect `navigator.connection` (`saveData`, `effectiveType`, `downlink`) and persisted EWMA (`vss_abr_bandwidth_bps`). Unless constrained (`saveData`, `2g`/`slow-2g`, `3g`, or a recent low speed measurement `< 1.1 Mbps`), **start optimistically on the highest rung fitting the device** (typically `1080p` on desktop) while keeping `currentLevel = -1` (Auto ABR armed).
3. **Active Mid-Fragment Bottleneck Guard + Bidirectional Stitching:**
   - Tighter EWMA half-lives (`abrEwmaFastVoD: 1.5`, `abrEwmaSlowVoD: 4.0`, `abrBandWidthFactor: 0.85`, `abrBandWidthUpFactor: 0.78`, `abrMaxWithRealBitrate: true`).
   - While `FRAG_LOADING` is active in Auto mode above level 0, run a lightweight watchdog (`200ms` interval): if Fragment 0 exceeds startup runway (`> 1800ms` without fast completion) or buffered runway gets low during a slow download (`> 1.35 * fragDuration` while `buf < 4s`), immediately downgrade `nextLoadLevel` / abort & restart Fragment 0 cleanly on a lower rung (`1080p -> 720p/480p`), persist the lower EWMA estimate, and automatically re-enable Auto (`nextLevel = -1`) so playback **stitches back up cleanly** whenever network bandwidth recovers.
4. **Low-Cost Backend Quick Wins (Next Backend Wave):**
   - Add `tower_http::compression::CompressionLayer` only for text manifests (`.m3u8`, `.mpd`), `/v1/videos`, and `/v1/diagnostics/logs` (bypass `.m4s`/`.mp4`/`.jpg` which are already compressed).
   - Add an in-process tiny `moka` cache for immutable manifest reads & rewritten `?profiles=` responses keyed by `(video_id, manifest_path, profiles_filter, etag)`.
   - Hover/focus speculative pre-warm (`fetch` `master.m3u8` + `init.mp4`) before clicking Play to eliminate initial manifest RTTs.

---

## 3. Part B — Future-Scale Architecture (HLD for YouTube-Comparable Scale)

```
Clients (Web/Mobile/TV)
   │  ▲
   │  │ Watch / Control API (/v1/*)           ┌───────────────────────────┐
   ├──┼──────────────────────────────────────►│ Control Plane (Stateless) │──► Postgres (Metadata + State)
   │  │                                       │ stream-api + Auth/Signing │──► Redis (Hot Manifests + RateLimit)
   │  │ Telemetry Beacons (/v1/telemetry/qoe) └───────────────────────────┘
   │  │                                                    │ Enqueue Job
   │  │ HLS/DASH Segments (/streams/*)                     ▼
   ▼  │                                       ┌───────────────────────────┐
Multi-CDN Edge (CloudFront / Cloudflare)      │ Event Bus (NATS/SQS+Kafka)│
   │  ▲ Cache Hit (>98%, 304/immutable)       └────────────┬──────────────┘
   │  │                                                    ▼
Origin Shield ──► Object Storage (S3/R2) ◄─── GOP-Split Map-Reduce Transcoders (K8s Spot GPU/CPU)
                   (Single-File Byte-Range CMAF + AV1/HEVC/H264 + VTT Sprites)
```

### Key HLD Pillars (High Scalability × Low Eng/Infra Cost)

1. **Single-File Byte-Range CMAF + Short 2s GOPs (Massive Cost + Latency Win):**
   - Package each rendition as **one single fragmented MP4** with **2-second closed GOPs** (`#EXT-X-BYTERANGE` in HLS / `SegmentBase` SIDX in DASH).
   - **Impact:** Drops S3/R2 object count per 1h 4-rung video from **`~7,200` PUT/GET objects -> `5` objects**, eliminates tiny-file `LIST`/delete churn, boosts edge cache efficiency, AND enables **2-second ABR switch granularity** + crisp startup.
2. **Distributed GOP-Split Map-Reduce Transcode DAG & Progressive Publishing:**
   - **Problem today:** A 2-hour video blocks one worker for 30+ minutes.
   - **HLD Solution:**
     1. *Fast Probe & GOP Split:* Split uploaded source at keyframe boundaries into 20s chunks (stream-copy `-c copy`, <5s CPU).
     2. *Parallel Worker Fan-Out:* Dispatch `(chunk_id, ladder)` tasks over `JobQueue` (`NATS JetStream` / `SQS`) to autoscaled Spot/Preemptible GPU (`NVENC`) or CPU (`SVT-AV1`/`x264`) workers (`Karpenter` scales to 0 when idle!).
     3. *Fast-Path Progressive Play:* Prioritize encoding **Chunk 0 + `480p`/`720p` first** and update manifest progressively (`LiveEvent` -> `VOD` once `ENDLIST` seals), letting creators watch/share seconds after upload finishes!
3. **Per-Title Content-Adaptive Encoding + Dual-Codec Ladder (35–50% Egress Savings):**
   - Measure scene complexity on a 10s sample (`CRF` pass bitrate / VMAF curve) so low-motion screencasts serve 1080p at `~1.1 Mbps` instead of fixed `5 Mbps` — simultaneously faster to load on poor connections and much cheaper on CDN egress.
   - Pair baseline `H.264` with conditional `AV1` / `HEVC` rungs on high-view-count assets (`tiering by popularity`: transcode `AV1` lazily only after video crosses >N views to keep compute spend optimal!).
4. **Strict Control-Plane / Data-Plane Split with Multi-CDN & Origin Shield:**
   - `stream-api` issues short-lived **Signed URLs / Signed Cookies** targeting CDN edge (`cdn.example.com/streams/{id}/...`); segment bytes NEVER transit application API pods.
   - Configure **Origin Shield** + aggressive cache keys (`Cache-Control: public, max-age=31536000, immutable` on content-addressed versioned manifest prefixes `/v/{build_hash}/...`).
   - Add client-side **Multi-CDN Steering** (HLS Content Steering `EXT-X-CONTENT-STEERING` / DASH `ContentSteering`) to shift live playback between CloudFront & Cloudflare mid-stream if a regional POP degrades.
5. **YouTube-Style UX Extras (High Leverage, Low Dev Effort):**
   - **Timeline Hover Storyboard Sprites:** Generate one sprite JPEG + WebVTT (`ffmpeg fps=1/5,scale=160:-1,tile=10x10`) per video during transcode for instant visual scrubbing.
   - **Client QoE Beacon (`POST /v1/telemetry/qoe`):** Batch anonymous playback metrics (`ttff_ms`, `rebuffer_count`, `rebuffer_ms`, `avg_bitrate_kbps`, `abr_switches`, `fatal_errors`) into Kafka -> ClickHouse to quantify every ABR tweak with real percentiles (`p50/p95/p99`).
   - **Content-Addressed Chunk Deduplication (`sha256`):** Skip re-transcoding duplicate uploads and store raw uploaded masters in S3 Intelligent-Tiering / Glacier with a `7-day` lifecycle expiration once CMAF verification passes.
