# Staged Implementation Plans (`/docs/plan/mcp`)

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement these plans stage-by-stage and task-by-task.

**Design Spec:** [2026-11-28-video-streaming-service-design.md](../../superpowers/specs/2026-11-28-video-streaming-service-design.md)  
**Architecture Audit:** [architecture-and-lld-audit.md](../../audit/architecture-and-lld-audit.md)  
**Architecture & Research:** [Docs Index](../../README.md)

---

## Phase 1 — Core MVP & Streaming Optimizations (Implemented)

```mermaid
flowchart TD
    S1["Stage 1: Workspace, Core Domain, SOLID Traits & Config"] --> S2["Stage 2: Storage (OpenDAL) & Metadata/Queue (SQLite)"]
    S1 --> S3["Stage 3: Media Probe, ABR Planner & FFmpeg Transcoder"]
    S2 --> S4["Stage 4: CMAF Packager, Webhooks & Worker Orchestrator"]
    S3 --> S4
    S2 --> S5["Stage 5: HTTP API (tus v1.0.0, REST, 202/206 Streaming) & Server CLI"]
    S4 --> S5
    S5 --> S6["Stage 6: Reference Web Player/UI, Docker & E2E Verification"]
    S6 --> S7["Stage 7: ETag/304 Caching, Watch Redirect & Diagnostics Logs"]
    S7 --> S8["Stage 8: 2s Single-File Byte-Range CMAF, ManifestCache, Compression & Scrubbing"]
```

| Stage | Plan Document | Deliverable & Verification Status |
| :--- | :--- | :--- |
| **Stage 1** | [stage-01-workspace-core-and-config.md](./stage-01-workspace-core-and-config.md) | Implemented — `stream-core` domain types, SOLID port traits, `figment` config loader |
| **Stage 2** | [stage-02-storage-and-metadata-adapters.md](./stage-02-storage-and-metadata-adapters.md) | Implemented — `OpenDalStorage`, `SqliteMetadataStore`, `SqliteJobQueue` |
| **Stage 3** | [stage-03-media-probe-planner-and-transcoder.md](./stage-03-media-probe-planner-and-transcoder.md) | Implemented — `FfprobeInspector`, `AbrLadderPlanner`, `FfmpegTranscoder` |
| **Stage 4** | [stage-04-cmaf-packager-and-worker-pipeline.md](./stage-04-cmaf-packager-and-worker-pipeline.md) | Implemented — `ShakaPackager` + `FfmpegHlsFallbackPackager`, `HttpWebhookNotifier`, `PipelineOrchestrator` |
| **Stage 5** | [stage-05-http-api-tus-and-delivery.md](./stage-05-http-api-tus-and-delivery.md) | Implemented — `axum 0.8` REST + `tus` v1.0.0 + `202`/`206` delivery + `stream-server` CLI |
| **Stage 6** | [stage-06-reference-player-docker-and-e2e.md](./stage-06-reference-player-docker-and-e2e.md) | Implemented — Reference test UI (to be deprecated post-testing), Dockerfile, E2E suite |
| **Stage 7** | [stage-07-youtube-abr-caching-watch-and-logging.md](./stage-07-youtube-abr-caching-watch-and-logging.md) | Implemented — `ETag`/`304`, `/watch/{id}`, `DiagnosticsLogStore` ring buffer |
| **Stage 8** | [stage-08-lld-implementation-plan.md](./stage-08-lld-implementation-plan.md) | Implemented — `2s` `SingleFileByteRange` CMAF, `ManifestCache`, `gzip`/`br` compression, storyboard `.vtt` |

---

## Phase 2 — Production B2B Platform Hardening, Cost Efficiency & Horizontal Scale (Approved Blueprints)

> **Scope Note:** Focused strictly on core backend engine reliability, performance, multi-tenant platform integration, and cloud cost reduction (`web/` demo client excluded).

```mermaid
flowchart TD
    S9["Stage 9: Zero-DB Hot Playback, Single-HEAD I/O & CDN Signing"] --> S13["Stage 13: Multi-Tenant Auth, Idempotency, Rate Limits & Webhook Outbox"]
    S10["Stage 10: Native S3 Multipart, Upload CAS & Orphan Sweeper"] --> S13
    S11["Stage 11: Read-First Queue, Remote Cancel, Parallel I/O & Split Runtimes"] --> S12["Stage 12: Parallel Packaging, Accurate Codecs & Chunked Transcode"]
    S11 --> S14["Stage 14: Postgres (SKIP LOCKED / NOTIFY), Prometheus Metrics & K8s Probes"]
    S13 --> S14
```

| Stage | Plan Document | Primary Flaws Resolved |
| :--- | :--- | :--- |
| **Stage 9** | [stage-09-zero-db-playback-and-storage-io-optimization.md](./stage-09-zero-db-playback-and-storage-io-optimization.md) | Eliminates DB lookup per segment (`ReadyStatusCache`), fixes double `stat()` in `open_read`, bounds manifest memory reads, adds `EdgeUrlSigner` CDN offload |
| **Stage 10** | [stage-10-native-s3-multipart-and-distributed-upload-state.md](./stage-10-native-s3-multipart-and-distributed-upload-state.md) | Eliminates O(N²) S3 `list`+`stat` & 2x sync finalize copy via native S3 Multipart + sub-5MiB buffering, atomic DB upload CAS, slowloris timeout, orphan reaper & presigned mode |
| **Stage 11** | [stage-11-distributed-worker-queue-cancellation-and-parallel-io.md](./stage-11-distributed-worker-queue-cancellation-and-parallel-io.md) | Fixes empty-queue `BEGIN IMMEDIATE` polling contention, adds remote worker cancel via heartbeat, LocalFS hardlink staging, parallel atomic upload, split `api`/`worker` bootstrap |
| **Stage 12** | [stage-12-media-pipeline-parallelism-and-codec-efficiency.md](./stage-12-media-pipeline-parallelism-and-codec-efficiency.md) | Parallelizes FFmpeg fallback packager, computes exact H.264 `CODECS` level (including portrait), optimizes HW VBR savings, adds GOP-split chunk DAG for long videos |
| **Stage 13** | [stage-13-multi-tenant-auth-security-and-platform-webhooks.md](./stage-13-multi-tenant-auth-security-and-platform-webhooks.md) | Enforces `ApiKey`/`JWT` `AuthPolicy` & strict `tenant_id` isolation, `Idempotency-Key` on `POST /v1/videos`, keyset cursor pagination, rate limits, transactional webhook Outbox |
| **Stage 14** | [stage-14-horizontal-scale-postgres-and-observability.md](./stage-14-horizontal-scale-postgres-and-observability.md) | Adds `PostgresMetadataStore` + `PostgresJobQueue` (`FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY`), Prometheus `/metrics` & OTel, K8s `/healthz/live` vs `/healthz/ready` |

---

## SOLID & LLD Principles Enforced Across All Stages

| Principle | How Applied in This Codebase |
| :--- | :--- |
| **Single Responsibility (SRP)** | `FfprobeInspector` only probes; `AbrLadderPlanner` only computes pure plans; `FfmpegTranscoder` only encodes intermediates; `Packager` only packages CMAF/HLS; `stream-api` only handles HTTP transport. |
| **Open/Closed (OCP)** | New storage (`GCS`, `Azure`), new codecs (`AV1`), new DB/queues (`Postgres`, `NATS`), and new auth (`API Key`, `JWT`) plug in via new adapter structs without editing `stream-core` or handlers. |
| **Liskov Substitution (LSP)** | `LocalFs` and `S3` share identical `StorageBackend` semantics; `Sqlite` and `Postgres` honor the same `MetadataStore`/`JobQueue` contracts; `ShakaPackager` and `FfmpegHlsFallbackPackager` honor `Packager`. |
| **Interface Segregation (ISP)** | `MetadataStore`, `JobQueue`, `StorageBackend`, `TranscodeEngine`, `Packager`, `AuthPolicy`, `ManifestCache`, `ReadyStatusCache`, `EdgeUrlSigner`, `MetricsRecorder`, and `WebhookNotifier` stay focused and minimal. |
| **Dependency Inversion (DIP)** | `stream-core` has zero dependencies on `axum`, `sqlx`, `opendal`, or `reqwest`; all outer crates depend inward on `stream-core` traits (`Arc<dyn Trait>`). |
