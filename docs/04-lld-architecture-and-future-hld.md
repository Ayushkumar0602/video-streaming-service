# 04 — Low-Level Design (LLD) & Future HLD Scaling Path

## 1. Design Principle: Ports & Adapters (Hexagonal Architecture)

To keep the codebase **loosely coupled** so future capabilities (S3/R2, Postgres, Redis/NATS, distributed GPU workers, live streaming, multi-tenant auth, DRM) plug in **without rewriting core business logic**, the workspace separates **domain contracts** from **infrastructure adapters**.

```mermaid
flowchart LR
    subgraph Inbound["Inbound Adapters (Driving)"]
        HTTP["REST / Tus HTTP API (Axum)"]
        CLI["Admin / Config CLI"]
        LIVE["[Future] RTMP / WHIP Live Ingest"]
    end

    subgraph Core["Application Core (Pure Rust Traits & Workflows)"]
        SVC["VideoService & Pipeline Orchestrator"]
        LADDER["AbrLadderPlanner"]
        PORTS["Core Ports: Storage, Queue, Metadata, Transcoder, Packager, Auth"]
    end

    subgraph Outbound["Outbound Adapters (Driven)"]
        FS["OpenDAL LocalFS / [Future] S3 & R2"]
        DB["SQLite / [Future] Postgres"]
        Q["In-Process SQLite Queue / [Future] Redis/NATS"]
        FF["FFmpeg CLI Transcoder"]
        SH["Shaka Packager v3 / FFmpeg fMP4 Fallback"]
        WH["Webhook Notifier"]
    end

    Inbound --> SVC
    SVC --> LADDER
    SVC --> PORTS
    PORTS --> Outbound
```

---

## 2. Cargo Workspace & Module Layout

```text
video-streaming-service/
├── Cargo.toml                  # Workspace manifest
├── stream.example.toml         # Documented developer configuration template
├── docs/                       # Research, architecture & design docs
├── crates/
│   ├── stream-core/            # Domain models, state machine, config schema, pure traits (Ports)
│   ├── stream-storage/         # OpenDAL-backed StorageBackend (LocalFS, S3/R2/MinIO)
│   ├── stream-metadata/        # MetadataStore trait + SQLite impl (+ future Postgres)
│   ├── stream-queue/           # JobQueue trait + durable SQLite-backed worker queue (+ future Redis/NATS)
│   ├── stream-media/           # ffprobe, AbrLadderPlanner, TranscodeEngine (FFmpeg), Packager (Shaka/FFmpeg)
│   ├── stream-api/             # Axum HTTP routes: uploads (tus/PUT), videos, manifests, stream delivery
│   └── stream-server/          # Main binary wiring config -> adapters -> API + embedded/standalone worker
└── web/                        # Decoupled reference web dashboard & HLS/DASH player (static HTML/JS)
```

---

## 3. Core LLD Trait Boundaries (`stream-core`)

Every volatile dependency sits behind an async trait with zero leakage of concrete types (`sqlx::SqlitePool`, `opendal::Operator`, `std::process::Command`) into `stream-core`:

### A. `StorageBackend`
```rust
#[async_trait]
pub trait StorageBackend: Send + Sync {
    async fn put_stream(&self, key: &str, reader: BoxAsyncRead) -> Result<u64, StorageError>;
    async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), StorageError>;
    async fn open_read(&self, key: &str, range: Option<RangeInclusive<u64>>) -> Result<ByteStream, StorageError>;
    async fn stat(&self, key: &str) -> Result<ObjectMeta, StorageError>;
    async fn delete_prefix(&self, prefix: &str) -> Result<(), StorageError>;
    /// Resumable chunked upload lifecycle (LocalFS sequential append in MVP; S3 Multipart in future HLD).
    async fn init_upload(&self, upload_id: &str, target_key: &str) -> Result<UploadHandle, StorageError>;
    async fn append_upload_chunk(&self, handle: &UploadHandle, offset: u64, reader: BoxAsyncRead) -> Result<u64, StorageError>;
    async fn finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> Result<(), StorageError>;
    /// Returns an external CDN/presigned URL if configured, otherwise None (API serves directly).
    fn public_url(&self, key: &str) -> Option<String>;
}
```
*Why this matters:* Switching from `./data` on local disk to Cloudflare R2 / AWS S3 requires changing `stream.toml` only—zero changes to upload, transcode, or delivery code, and resumable `tus` uploads stay compatible across multi-replica `--mode api` scaling.

### B. `MetadataStore` & `JobQueue`
- **`MetadataStore`:** CRUD + atomic state transitions (`uploading → queued → processing → ready | failed`) for `VideoAsset`, `Rendition`, and `UploadSession`.
- **`JobQueue`:** `enqueue(TranscodeJob)`, `claim_next(worker_id)` (with lease/visibility timeout so crashed workers don't strand jobs!), `heartbeat(job_id)`, `complete(job_id)`, `fail(job_id, retryable)`.
- *Why SQLite-backed durable queue in MVP?* Even if the local server restarts mid-transcode, leased jobs automatically recover without requiring Redis or RabbitMQ on day one.

### C. `TranscodeEngine` & `Packager`
- **`TranscodeEngine`:** Takes a local/staged input path + `AbrPlan` → produces encoded elementary/MP4 intermediate files + thumbnail + progress callback.
- **`Packager`:** Takes encoded intermediate streams + `PackageSpec` (`cmaf`, `segment_duration`, optional `encryption`) → outputs `master.m3u8`, `manifest.mpd`, `init.mp4`, and `.m4s` files.
- *Why separate `TranscodeEngine` and `Packager`?*
  1. Allows **FFmpeg + Shaka Packager** today, or **FFmpeg-only HLS fMP4 fallback** if Shaka isn't installed.
  2. Allows future **chunked distributed transcoding** (many workers encode 6s chunks → one packager stitches manifests) or **Just-In-Time (JIT) manifest rewriting** without changing the rest of the pipeline.

### D. `IngestSource` (Future Live Streaming Seam)
- `VideoAsset` models `source_type: VodUpload | LiveStream` and `manifest_mode: Vod | LiveSlidingWindow`.
- In v1, only `VodUpload` is implemented.
- In v2 (Live), an `RtmpIngest` or `WhipIngest` adapter pushes continuous 2-second GOP-aligned segments into the exact same `Packager` + `StorageBackend` interfaces and flips `#EXT-X-PLAYLIST-TYPE` from `VOD` to sliding-window `EVENT`/`LIVE` without touching storage, delivery, or client APIs.

### E. `AuthPolicy` (Future Multi-Tenant / Signed URL Seam)
- MVP uses `AllowAllPolicy` (zero auth friction on localhost).
- Future HLD plugs in `ApiKeyTenantPolicy` (isolating `videos/{tenant_id}/{video_id}/...` and upload quotas) and `HmacSignedUrlPolicy` (verifying expiring tokens on `master.m3u8` / `.m4s` requests).

---

## 4. Evolution from Local MVP (LLD) to Global Scale (HLD)

| Component | Phase 1: Local-First MVP | Phase 2: Production Single/Multi-VM | Phase 3: Hyperscale / YouTube-Grade HLD |
| :--- | :--- | :--- | :--- |
| **API + Worker** | Single `stream-server` process (`--mode=all`) | Separate `--mode=api` and `--mode=worker` processes | Autoscaled stateless API pods + GPU spot worker pool |
| **Storage** | `OpenDAL` `Fs` (`./data`) | `OpenDAL` `S3` (MinIO / R2 / AWS S3) | S3 + Intelligent-Tiering + Origin Shield + Multi-CDN |
| **Metadata** | Embedded SQLite (`./data/stream.db`) | PostgreSQL (`sqlx`) | Primary/Read-replica Postgres + Redis metadata cache |
| **Job Queue** | SQLite lease queue | Redis Streams / NATS JetStream | Kafka / SQS with chunk-level fan-out (`MapReduce` transcoding) |
| **Ingestion** | Tus / PUT streaming to LocalFS | Tus / S3 Multipart direct-to-bucket | Edge upload gateway + RTMP/WHIP/SRT live ingest |
| **Packaging** | Shaka Packager (pre-packaged CMAF) | Shaka Packager + CDN immutable cache | JIT edge manifest rewriting + CENC/CBCS Multi-DRM |
| **Encoding** | Single-node FFmpeg (auto HW / CPU) | Per-title ladder + SVT-AV1 option | Temporal chunk fan-out + VMAF per-scene encoding |
