# Staged Implementation Plans (`/docs/plan/mcp`)

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement these plans stage-by-stage and task-by-task.

**Design Spec:** [2026-11-28-video-streaming-service-design.md](../../superpowers/specs/2026-11-28-video-streaming-service-design.md)  
**Architecture & Research:** [Docs Index](../../README.md)

---

## Stage Roadmap & Dependency Order

```mermaid
flowchart TD
    S1["Stage 1: Workspace, Core Domain, SOLID Traits & Config"] --> S2["Stage 2: Storage (OpenDAL) & Metadata/Queue (SQLite)"]
    S1 --> S3["Stage 3: Media Probe, ABR Planner & FFmpeg Transcoder"]
    S2 --> S4["Stage 4: CMAF Packager, Webhooks & Worker Orchestrator"]
    S3 --> S4
    S2 --> S5["Stage 5: HTTP API (tus v1.0.0, REST, 202/206 Streaming) & Server CLI"]
    S4 --> S5
    S5 --> S6["Stage 6: Decoupled Web Player/UI, Docker & E2E Verification"]
```

| Stage | Plan Document | Deliverable & Independent Verification |
| :--- | :--- | :--- |
| **Stage 1** | [stage-01-workspace-core-and-config.md](./stage-01-workspace-core-and-config.md) | Compilable Cargo workspace, `stream-core` domain types, all 7 SOLID port traits, `figment` config loader, and unit tests |
| **Stage 2** | [stage-02-storage-and-metadata-adapters.md](./stage-02-storage-and-metadata-adapters.md) | `OpenDalStorage` (`fs` + `s3` config + chunked upload), `SqliteMetadataStore` + `SqliteJobQueue` (WAL, lease recovery, cancellation state) |
| **Stage 3** | [stage-03-media-probe-planner-and-transcoder.md](./stage-03-media-probe-planner-and-transcoder.md) | `FfprobeInspector` (rotation, VFR, audio detection), `AbrLadderPlanner`, `FfmpegTranscoder` (HW detect, CFR, capped CRF, progress, cancel) |
| **Stage 4** | [stage-04-cmaf-packager-and-worker-pipeline.md](./stage-04-cmaf-packager-and-worker-pipeline.md) | `ShakaPackager` + `FfmpegHlsFallbackPackager`, `HttpWebhookNotifier` (HMAC + retries), `PipelineOrchestrator` |
| **Stage 5** | [stage-05-http-api-tus-and-delivery.md](./stage-05-http-api-tus-and-delivery.md) | `axum 0.8` REST + strict `tus` v1.0.0 + `202` readiness + `?profiles=` + `206` Range delivery + `stream-server` CLI |
| **Stage 6** | [stage-06-reference-player-docker-and-e2e.md](./stage-06-reference-player-docker-and-e2e.md) | Decoupled `web/` UI (`hls.js` + `shaka-player` + chunked upload), multi-arch `Dockerfile`, `stream.example.toml`, E2E test suite |

---

## SOLID & LLD Principles Enforced Across All Stages

| Principle | How Applied in This Codebase |
| :--- | :--- |
| **Single Responsibility (SRP)** | `FfprobeInspector` only probes; `AbrLadderPlanner` only computes pure plans; `FfmpegTranscoder` only encodes intermediates; `Packager` only packages CMAF/HLS; `stream-api` only handles HTTP transport. |
| **Open/Closed (OCP)** | New storage (`GCS`, `Azure`), new codecs (`AV1`), new queues (`Redis`, `NATS`), and new ingest (`RTMP`/`WHIP`) plug in via new adapter structs without editing `stream-core` or existing adapters. |
| **Liskov Substitution (LSP)** | `LocalFs` and `S3` share identical `StorageBackend` semantics (including `init_upload`/`append_upload_chunk`/`finalize_upload` and `NotFound` errors); `ShakaPackager` and `FfmpegHlsFallbackPackager` honor the same `Packager` contract. |
| **Interface Segregation (ISP)** | `MetadataStore`, `JobQueue`, `StorageBackend`, `TranscodeEngine`, `Packager`, `AuthPolicy`, and `WebhookNotifier` are small, cohesive traits—handlers and workers depend only on the ports they call. |
| **Dependency Inversion (DIP)** | `stream-core` has zero dependencies on `axum`, `sqlx`, `opendal`, or `reqwest`; all outer crates depend inward on `stream-core` traits (`Arc<dyn Trait>`). |

---

## Future Extension Hooks (Zero-Rewrite Guarantees)

1. **Live Streaming (RTMP / WHIP / SRT):** `VideoAsset.source_type: SourceType` (`VodUpload` today, `LiveStream` tomorrow) and `ManifestMode` (`Vod`, `LiveSlidingWindow`) are baked into `stream-core` from Stage 1.
2. **S3 / Cloudflare R2 / MinIO:** `OpenDalStorage` in Stage 2 already builds the `s3` operator from `StorageConfig`; Stage 5 supports `public_base_url` manifest rewriting for direct CDN/S3 offloading.
3. **AV1 & Per-Title Encoding:** `Codec` enum (`H264`, future `Av1`, `Hevc`) and `AbrProfile` custom overrides live in `stream-core`; `AbrLadderPlanner` is a pure function easily extended with complexity analysis later.
4. **Multi-Tenant Auth, Signed URLs & DRM:** `AuthPolicy` trait sits in `stream-core` and is invoked by `stream-api` middleware (`AllowAllAuthPolicy` in MVP → `ApiKeyTenantPolicy` + `SignedUrlPolicy` later); `PackageSpec` reserves `encryption: Option<EncryptionSpec>` for future CENC/CBCS DRM.
