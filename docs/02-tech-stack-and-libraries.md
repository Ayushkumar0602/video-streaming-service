# 02 — Language, Tech Stack & Libraries

## 1. Language Selection: Rust vs C++ vs Go

A video streaming service has two distinct performance surfaces:
1. **Media Processing Plane:** Decoding, scaling, filtering, encoding, and CMAF segment packaging.
2. **Control & Delivery Plane:** Resumable chunked uploads, job scheduling, metadata persistence, manifest generation, and high-concurrency byte/segment serving.

Importantly, **FFmpeg's C and hand-tuned SIMD assembly kernels perform the actual codec math regardless of backend language.** Therefore, the host language choice governs **memory safety on untrusted inputs**, **delivery latency predictability**, **idle RAM/VM cost**, and **long-term modularity**.

| Criterion | Rust (Chosen) | Go | C++ |
| :--- | :--- | :--- | :--- |
| **Execution Speed & Delivery Latency** | **Maximum.** Zero GC pauses; deterministic tail latency when streaming concurrent `.m4s` segments and byte-ranges. | High for control planes, but GC pauses and runtime memory overhead grow under heavy streaming I/O; Cgo bottlenecks per-frame work. | **Maximum.** Same raw throughput as Rust, zero GC. |
| **Idle Footprint / VM Cost** | **~20–40 MB RAM**, single native binary. Ideal for cheap small VMs & local dev. | Moderate (~30–80 MB+ with GC heap headroom). | Very low, but prone to leaks without strict sanitization. |
| **Memory Safety (Untrusted Uploads)** | **Compile-time guaranteed.** Buffer overflows, UAF, data races prevented by borrow checker. | Safe in pure Go, **unsafe across Cgo** if wrapping C media libs. | **Manual.** High CVE/segfault risk parsing malformed user video containers. |
| **Architecture & LLD Boundaries** | **Traits + Generics/Trait Objects** enforce clean port/adapter contracts at compile time. | Interfaces are implicit and lightweight; great for rapid CRUD. | Header/interface boilerplate; slower refactoring velocity. |
| **Future Live Streaming Readiness** | **Best-in-class.** Can later move hot-path RTMP/WHIP/WebRTC/LL-HLS packet parsing in-process (e.g., `webrtc-rs`, `tokio`) without rewriting the service. | Fine for signaling/control, weaker for ultra-low-latency in-process media packet loops. | Strong for media, high maintenance cost for HTTP/API ecosystem. |
| **Contributor Curve** | Moderate-steep initially, offset by strict workspace modularity and compiler safety nets. | Fastest initial onboarding. | Steep + footguns. |

**Decision:** **Rust** gives us minimum infrastructure cost, zero-GC segment delivery, compile-time LLD interface enforcement, and a seamless upgrade path into in-process live streaming protocols later.

---

## 2. Subprocess Media Execution vs In-Process FFI (`rsmpeg` / `libav*`)

| Dimension | Managed Subprocesses (`FFmpeg` + `Shaka Packager`) *(Chosen)* | In-Process FFI (`rsmpeg` / `libav*`) |
| :--- | :--- | :--- |
| **Crash Isolation** | **Total.** A malformed upload triggering a segfault or OOM inside a C decoder only kills that single child job; the API/worker stays up and marks the job failed. | **None.** A C decoder segfault crashes the entire Rust worker process. |
| **Open-Source Licensing** | **Clean MIT/Apache-2.0 core.** Invoking external `ffmpeg` / `packager` binaries avoids GPL/LGPL static linking restrictions (`libx264` is GPL). | Linking `libx264` forces GPL compliance on the whole binary unless restricted to LGPL builds. |
| **Cross-Platform Builds** | `cargo build` compiles fast on macOS/Linux without needing `libclang` + `ffmpeg-dev` C headers at compile time. | Complex C header/linker setup across macOS arm64 and Linux distros. |
| **Progress & Cancellation** | Clean via FFmpeg `-progress pipe:1` structured key-value stdout + process kill on cancellation/timeout. | Direct callbacks, harder cancellation around blocking C calls. |

**Decision:** Drive **`ffmpeg` / `ffprobe`** and **`packager` (Shaka Packager v3)** as managed child processes behind Rust traits (`TranscodeEngine`, `Packager`), with full structured progress parsing, timeouts, and stderr capture.

---

## 3. Media Toolchain: FFmpeg + Shaka Packager v3

### Why Two Specialized Tools?
- **FFmpeg (`ffmpeg` + `ffprobe`):** Unmatched codec, filter, scaling, thumbnailing, and hardware acceleration support (`VideoToolbox`, `NVENC`, `QSV`, `VAAPI`, `libx264`, `libsvtav1`, `aac`). However, FFmpeg's built-in DASH/HLS muxer struggles to produce a single unified CMAF output cleanly shared by both HLS and DASH with full spec compliance.
- **Shaka Packager v3 (`google/shaka-packager`):** Purpose-built by Google for **CMAF (`fMP4`) packaging**, emitting both `master.m3u8` (HLS v7+) and `manifest.mpd` (MPEG-DASH) pointing to the **exact same `.m4s` segment files**, with native `darwin-arm64`, `linux/amd64`, and `linux/arm64` binaries/Docker images. Also supports Common Encryption (`cenc`/`cbcs`) when DRM is added in future scope.
- **Zero-Extra-Binary Fallback:** Because our `Packager` trait decouples packaging from transcoding, we can support:
  1. `ShakaPackager` *(Default / Recommended)*: Full dual HLS + DASH CMAF output.
  2. `FfmpegFmp4Packager` *(Minimal fallback)*: Uses `ffmpeg -f hls -hls_segment_type fmp4` for HLS-only `fMP4` if a local developer only has `ffmpeg` installed without `packager`.

---

## 4. Selected Rust Crates & External Libraries

| Layer | Crate / Library | Why Chosen |
| :--- | :--- | :--- |
| **Async Runtime** | `tokio` | Industry-standard async I/O, subprocess management (`tokio::process`), graceful shutdown, timers. |
| **HTTP API & Streaming** | `axum` + `tower-http` | Ergonomic type-safe routing, streaming `Body`, CORS, request tracing, `206 Partial Content` / Range support. |
| **Storage Abstraction** | `opendal` (Apache OpenDAL) | Unified async `Operator` for **LocalFS** (`services-fs`) and **S3 / R2 / MinIO** (`services-s3`) with built-in retry/logging layers and streaming multipart writes. |
| **Metadata DB** | `sqlx` | Compile-time checked async SQL supporting **SQLite** (zero-dependency local MVP) and **PostgreSQL** (future multi-node HLD) behind a `MetadataStore` trait. |
| **Configuration** | `figment` + `serde` | Layered developer configuration: built-in defaults → `stream.toml` → `STREAM_*` env vars. |
| **Observability** | `tracing` + `tracing-subscriber` | Structured JSON/pretty logs with `video_id` and `job_id` spans. |
| **Error Handling** | `thiserror` + `anyhow` | Typed domain errors inside core crates; rich context in binaries. |
| **IDs & Time** | `uuid` (v7 time-ordered) + `chrono` | Sortable, collision-free `video_id` / `job_id` values. |
| **Reference Web Player** | `hls.js` + `shaka-player` (static HTML/JS) | Decoupled client demo consuming the REST + manifest endpoints directly; zero build-step coupling to the Rust core. |

---

## 5. Hardware Acceleration Strategy (Cost & Speed)

Transcoding CPU time is the #1 compute cost in video streaming. Our `TranscodeEngine` probes available encoders at startup (or reads `transcoder.accel = "auto" | "videotoolbox" | "nvenc" | "vaapi" | "qsv" | "cpu"`):

1. **Apple Silicon (macOS local dev):** `h264_videotoolbox` — near-instant, ultra-low-power hardware encoding for fast local MVP feedback loops.
2. **NVIDIA GPUs (Linux VMs / cloud GPU nodes):** `h264_nvenc` / `av1_nvenc` — high stream density per card.
3. **Intel/AMD Linux VMs:** `h264_qsv` / `h264_vaapi`.
4. **Universal CPU Fallback:** `libx264` (preset `veryfast`/`medium` with Capped CRF) + optional `libsvtav1` (preset `6` for high-efficiency VOD catalogs where egress bandwidth outweighs CPU cost).
