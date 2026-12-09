# Video Streaming Service

Self-hosted, vendor-neutral adaptive bitrate (ABR) VOD transcoding and **CMAF (HLS + MPEG-DASH)** streaming platform written in Rust. Designed around strict Low-Level Design (LLD) ports and **three cleanly separated deployment planes** — running on a single laptop (`SQLite` + `LocalFS` via `stream-server --mode all`) and scaling cleanly to multi-replica Control Planes, edge Playback nodes, and DB-less Spot/GPU Worker pools (`PostgreSQL` + `S3` / `R2` / `GCS` / `AzBlob`).

---

## Architecture Overview (3-Plane Split)

1. **Control Plane (`stream-control-plane` / `stream-api`)**: Owns tenant isolation, OIDC/JWT/API-Key RBAC, upload sessions (Single PUT, TUS resumable, presigned PUT, multipart presigned), Storage/BYOS profiles, manifest GitOps (`streamctl`), leader-elected cleanup/outbox maintenance, Admin UI (`/admin/`), Studio UI (`/`), and the HTTPS Worker Control API (`/v1/internal/workers/*`).
2. **Stream Delivery Plane (`stream-playback` / `stream-playback-api`)**: Lean, media-tool-free read/delivery service serving `/streams/{id}/*`, `/v1/videos/{id}/abr-config`, and `/watch/{id}`. Supports `X-Playback-Token`, `HttpOnly` signed cookies (`stream_pb`), `?token=` playback tokens with automatic relative playlist propagation, `direct_segment_uris` zero-hop delivery, CDN signing (`cloudfront_prefix`, `cloudfront_signed_url`, `cloudflare_hmac`, `presigned_get`), and AES-128 key delivery. Zero `ffmpeg`, zero upload/admin routes, and zero DB migrations.
3. **Worker Plane (`stream-worker` + `stream-media` or Custom BYO Workers)**: `ffprobe` inspection → no-upscale ABR planning (`360p`–`2160p`) → H.264/AAC FFmpeg transcoding (auto hardware acceleration or CPU `libx264`) inside a sandboxed subprocess runner (`-protocol_whitelist`, `-format_whitelist`, timeouts, byte bounds, `-pgid killpg`) → Shaka Packager / FFmpeg fMP4 CMAF output. Supports both direct-SQL cluster workers (`--mode worker`) and **DB-less, secret-less remote workers** (`STREAM_CONTROL_PLANE_URL`, or custom developer pipelines in Python/Go/NVIDIA GPU over `/v1/internal/workers/*`).

```text
crates/
├── stream-core          # Domain models, Config, Manifests, AES-128/Cancellation crypto, Port traits
├── stream-storage       # OpenDAL (LocalFS, S3/R2, GCS, AzBlob), AEAD credential encryption, SSRF guards
├── stream-metadata      # PostgreSQL & SQLite metadata stores, explicit migrations, PG LISTEN/NOTIFY bus
├── stream-queue         # Durable SQL JobQueue + optional Redis Streams & HTTP queue bridges
├── stream-http-core     # Shared Auth/OIDC, ManifestCache, ReadyStatusCache, Range, RateLimiter, CORS/CSP
├── stream-playback-api  # Lean delivery router (/streams/*, /abr-config, /watch/*)
├── stream-api           # Control Plane API (/v1/videos, /v1/uploads, /v1/admin/*, /v1/internal/workers/*)
├── stream-media         # Sandboxed ffprobe, ABR planner, FFmpeg transcoder, Shaka/FFmpeg CMAF packager
├── stream-worker        # DB-less HttpWorkerControlClient + MediaPipelineRunner + AWS/K8s/Webhook dispatch
├── stream-server        # Binaries: stream-control-plane, stream-playback, stream-worker, stream-server
└── streamctl            # GitOps & ops CLI (login, diff, apply, rollback, storage, jobs, blueprint)
```

---

## Quickstart

### Option 1: Docker Compose (Single-Node All-in-One)

```bash
docker compose up --build
```

- **Reference Web Studio & ABR Player:** `http://localhost:8080`
- **Health & Capabilities:** `http://localhost:8080/healthz`
- Persistent state (`SQLite` + storage) is stored in Docker volume `stream_data` (`/data`).

#### Split Container Targets (`Dockerfile`) & Hardened 3-Plane Compose

The multi-stage [`Dockerfile`](./Dockerfile) pins base images by `@sha256:` digest and builds **4 non-root (`10001:10001`) targets** (with built-in `--healthcheck` probes on the 3 HTTP targets — `control-plane`, `playback`, and `all-in-one` — and `HEALTHCHECK NONE` on `worker`):

```bash
# 1. Control plane only (HTTP API + web/ UI; no ffmpeg, ffprobe, or shaka-packager)
docker build --target control-plane -t stream-control-plane .

# 2. Stream delivery plane only (edge /streams/*, /watch/*, /abr-config; zero ffmpeg/migrations)
docker build --target playback -t stream-playback .

# 3. Worker only (ffmpeg + ffprobe + shaka-packager; no web/ UI)
docker build --target worker -t stream-worker .

# 4. All-in-one dev/single-node image
docker build --target all-in-one -t stream-server .

# Run a DB-less one-shot worker over HTTPS Worker Control API
docker run --rm \
  -e STREAM_CONTROL_PLANE_URL="https://cp.internal" \
  -e STREAM_WORKER_CONTROL_TOKEN="<32+-byte-token>" \
  stream-worker --mode worker-once --claim-next

# Or boot the hardened 3-plane production Compose stack (Postgres + read_only + non-root 10001:10001)
docker compose -f docker-compose.production.yml up -d --build
```

### Option 2: Native macOS / Linux (Local Dev)

**Prerequisites:** Rust (`1.75+`), `ffmpeg` + `ffprobe` on `PATH`, optional `packager` (Shaka Packager v3).

```bash
cp stream.example.toml stream.toml
cargo run -p stream-server -- --config stream.toml --mode all
```

### Dedicated Plane Binaries (Production Split)

```bash
# 1. Control Plane (owns DB migrations, uploads, admin UI, dispatch, worker API)
stream-control-plane --config stream.toml --web-dir ./web

# 2. Stream Delivery Plane (playback & manifests only; zero DB migrations / ffmpeg)
stream-playback --config stream.toml

# 3. DB-less Worker Plane (polls Control Plane over HTTPS; zero DB / master keys)
stream-worker --mode worker --control-plane-url https://cp.internal --control-token "$STREAM_WORKER_CONTROL_TOKEN"
```

---

## Canonical Documentation (`usage-docs/`)

Use [**`usage-docs/README.md`**](./usage-docs/README.md) as the authoritative reference:
- [01 — Configuration, Env Vars & Deployment Modes](./usage-docs/01-configuration-and-deployment.md)
- [02 — Upload & Video Ingestion API (Put, TUS, Presigned, Multipart)](./usage-docs/02-upload-and-ingest-api.md)
- [03 — Streaming Playback, Edge Signing, Signed Cookies & ABR](./usage-docs/03-streaming-playback-and-cdn.md)
- [04 — Authentication, RBAC, Multi-Tenancy & Hardened Security](./usage-docs/04-auth-rbac-and-multi-tenancy.md)
- [05 — Multi-Cloud & BYOS Storage Profiles](./usage-docs/05-storage-profiles-and-byos.md)
- [06 — Declarative GitOps Manifests & `streamctl` CLI](./usage-docs/06-declarative-manifests-and-streamctl.md)
- [07 — Operations, Remote Workers, Admin UI & Production Runbook](./usage-docs/07-operations-workers-ui-and-production-test-runbook.md)
- [08 — 3-Plane Architecture & DB-less Custom Worker Protocol](./usage-docs/08-custom-worker-plane-and-three-plane-architecture.md)

---

## Developer Verification & Review Quickstart

```bash
# 1. Workspace Rust unit & integration tests (PostgreSQL/live-Shaka tests are gated behind #[ignore])
cargo test --workspace -- --test-threads=2
cargo clippy --workspace --all-targets -- -D warnings

# 2. Documentation & Axum route parity check
python3 -B scripts/verify_docs_parity.py --self-test
python3 -B scripts/verify_docs_parity.py

# 3. Admin Portal & Studio JS syntax and unit tests
find web -type f \( -name '*.js' -o -name '*.mjs' \) -print0 | xargs -0 -n1 node --check
node --test scripts/check_admin_ui.mjs web/*.test.mjs web/admin/js/*.test.mjs

# 4. Multi-replica chaos & custom BYO Python worker E2E (2 Control Plane + 2 Playback + worker SIGKILL recovery)
python3 -B scripts/e2e_three_plane_chaos.py

# 5. Reproducible local transcode benchmark harness
python3 -B scripts/benchmark_transcode.py --self-test
```
