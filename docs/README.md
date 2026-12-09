# Video Streaming Service — Research & Architecture Documentation

> **Note:** This directory contains early design research, historical audits, and superseded operational guides. For the **canonical, parity-checked operator & API documentation** (3-plane deployment, `streamstudio.io/v1alpha1` & `v1alpha2`, `[kms]`, `[queue]`, quotas, and custom worker protocol), start at [**`usage-docs/README.md`**](../usage-docs/README.md).

An open-source, self-hostable adaptive bitrate (ABR) video streaming engine engineered with **strict Low-Level Design (LLD) boundaries** so it runs cheaply on a single local machine/VM (`SQLite` + `LocalFS`) today and scales out horizontally (`PostgreSQL` + `S3`/`R2`/`GCS`/`AzBlob`, distributed GPU workers, CDN Origin Shield) without rewriting core code.

---

## Documentation Index

1. **[01 — Protocols & Adaptive Bitrate (ABR) Research](./01-research-protocols-and-abr.md)**
   - Deep dive into HLS (`master.m3u8` / `index.m3u8`), MPEG-DASH (`.mpd`), and **CMAF (`fMP4`) single-storage packaging**.
   - GOP/keyframe alignment, segment sizing (`6s` VOD vs `2s` Live), and `.m4s` segments vs single-file `EXT-X-BYTERANGE`.
   - Analysis of [ImageKit ABR Streaming](https://imagekit.io/docs/adaptive-bitrate-streaming) and which patterns we adopt (`sr-` style ladder selection, no-upscale rule, `202` processing vs `200` ready lifecycle).

2. **[02 — Language, Tech Stack & Libraries](./02-tech-stack-and-libraries.md)**
   - Benchmark & trade-off analysis: **Rust vs C++ vs Go** for a media orchestration and delivery engine.
   - Selected Rust stack (`axum`, `tokio`, `opendal`, `sqlx`, `figment`, `tracing`) and media toolchain (`FFmpeg` + `Shaka Packager v3`).
   - Licensing, crash isolation, and hardware acceleration (`VideoToolbox`, `NVENC`, `VAAPI`/`QSV`, CPU `libx264`/`libsvtav1`).

3. **[03 — Processing Pipeline, Storage & Cost Optimization](./03-pipeline-storage-and-cost-optimization.md)**
   - End-to-end VOD ingestion (`tus` resumable chunked upload), probing, smart ABR ladder planning, parallel transcoding, and CMAF packaging.
   - Unified storage key layout for **Local Filesystem** and **S3-compatible object storage** (AWS S3, Cloudflare R2, MinIO).
   - Quantified cost-optimization levers (single-storage CMAF, capped CRF, no-upscaling, raw mezzanine cleanup/tiering, immutable CDN caching).

4. **[04 — LLD Boundaries & Future HLD Scaling Path](./04-lld-architecture-and-future-hld.md)**
   - Hexagonal / Ports-and-Adapters crate architecture and Rust trait contracts.
   - How MVP (`LocalFS` + `SQLite` + in-process queue + VOD upload) evolves cleanly to HLD (`S3/R2` + `Postgres` + `Redis/NATS` + distributed GPU workers + `RTMP/WHIP` Live streaming + Multi-tenant Auth/DRM).

5. **[05 — End-to-End Video Flow (Upload, Encoding & Network Serving)](./05-end-to-end-video-flow.md)**
   - Step-by-step walkthrough of how a video flows from resumable chunked upload through `ffprobe` + single-decode multi-format FFmpeg encoding + CMAF packaging to adaptive HLS/DASH playback and CDN offloading over the network.

6. **[Design Specification (Formal Spec)](./superpowers/specs/2026-11-28-video-streaming-service-design.md)**
   - Complete project specification covering goals, non-goals, anti-goals, MVP configuration, REST API surface, readiness states, and builder handoff boundaries.

7. **[Staged Implementation Plans (`/docs/plan/mcp`)](./plan/mcp/README.md)**
   - 6-stage TDD implementation plans covering Rust workspace, OpenDAL storage, SQLite metadata/queue, FFmpeg/Shaka media pipeline, `tus` v1.0.0 + Axum API, decoupled web player, Docker, and E2E tests.
