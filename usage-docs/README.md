# Video Streaming Service — Usage & Production Reference (`usage-docs`)

Welcome to the operator, developer, and integrator reference for **Video Streaming Service** (`stream-control-plane`, `stream-playback`, `stream-worker`, single-binary `stream-server`, and `streamctl`).

This directory documents the implemented configuration schema, HTTP API routes, 3-plane deployment topologies, authentication & hardening invariants, storage integrations, declarative manifests, CLI commands, and DB-less custom worker contracts. Route coverage and key configuration parity are mechanically checked in CI via [`scripts/verify_docs_parity.py`](../scripts/verify_docs_parity.py).

---

## Documentation Index

| Document | Scope Covered |
| :--- | :--- |
| [01-configuration-and-deployment.md](./01-configuration-and-deployment.md) | `stream.toml`, `STREAM_*` env vars, standalone secrets (`STREAM_MASTER_KEY`, `STREAM_WORKER_CONTROL_TOKEN`, AWS/K8s creds), 4-target `Dockerfile` & `docker-compose.production.yml`, `[kms]`, `[queue]`, `streams_rate_limit_*`, and `[transcoder]` hardware/chunking options. |
| [02-upload-and-ingest-api.md](./02-upload-and-ingest-api.md) | Video creation (`POST /v1/videos`), all **4 upload strategies** (Single `PUT`, `TUS` resumable, direct presigned `PUT`, multipart presigned), client progress reporting (`/v1/uploads/{upload_id}/progress`), resumption, pagination (`GET /v1/videos`), deletion, and webhooks. |
| [03-streaming-playback-and-cdn.md](./03-streaming-playback-and-cdn.md) | Playback routes (`/streams/{id}/*`, `/watch/{id}`, `/v1/videos/{id}/abr-config`), `/streams/*` burst rate limiter, private signed cookies (`POST /v1/videos/{id}/playback-session`), `X-Playback-Token`, `?token=` playlist propagation, `direct_segment_uris` zero-hop delivery, `EdgeSigningMode`, AES-128 keys, and ABR ladders. |
| [04-auth-rbac-and-multi-tenancy.md](./04-auth-rbac-and-multi-tenancy.md) | Auth modes (`disabled`, `api_key`, `jwt`, `oidc`), dynamic RBAC keys, per-tenant quotas (`/v1/admin/quotas*`, `"*"` wildcard fallback), private stream origin protection (`direct_*_url` suppression), `admin_listen_addr`, and `security.hardened` fail-closed rules. |
| [05-storage-profiles-and-byos.md](./05-storage-profiles-and-byos.md) | Multi-cloud & tenant BYOS storage profiles (`r2`, `s3`, `gcs`, `azblob`), per-profile `upload_mode`, `edge_delivery`, `signed_url_ttl_secs`, `delete_raw_after_ready`, `PATCH .../settings`, and CORS playback probe. |
| [06-declarative-manifests-and-streamctl.md](./06-declarative-manifests-and-streamctl.md) | GitOps YAML schemas (`streamstudio.io/v1alpha1` & `v1alpha2`: `DeploymentManifest`, `RuntimePolicy`, `DispatchPolicy`, `StorageProfile`, `TenantQuota`, `PlaybackPlane`, `DistributedTranscode`), `/v1/admin/manifest*`, `/v1/admin/blueprints/*` (including 3-plane blueprints), and full `streamctl` CLI reference. |
| [07-operations-workers-ui-and-production-test-runbook.md](./07-operations-workers-ui-and-production-test-runbook.md) | Health probes, Prometheus `/metrics`, `/v1/admin/*` operational endpoints (overview, jobs, uploads, videos/timeline, workers, deletions, outbox, quotas), Admin Web UI (`/admin/`), Studio JWT expiry banner, empirical benchmarking (`scripts/benchmark_transcode.py`), and Production Traffic Test Runbook. |
| [08-custom-worker-plane-and-three-plane-architecture.md](./08-custom-worker-plane-and-three-plane-architecture.md) | 3-plane separation (`Control Plane`, `Playback Plane`, `Worker Plane`), DB-less HTTPS Worker Control API (`/v1/internal/workers/jobs/*`), distributed GOP chunk DAG (`split -> fanout -> chunk-complete -> stitch`), CUDA/QSV/VAAPI zero-copy pipelines, lease fencing, and custom worker integration. |

---

## 5-Minute Local Quickstart (Single-Binary Dev Mode)

1. **Generate a 32-byte master encryption key:**
   ```bash
   export STREAM_MASTER_KEY="$(openssl rand -hex 32)"
   ```

2. **Copy example config:**
   ```bash
   cp stream.example.toml stream.toml
   ```

3. **Start all planes in one process (`all` mode):**
   ```bash
   cargo run --release -p stream-server -- --config stream.toml --mode all
   ```
   Verify health:
   ```bash
   curl -fsS http://127.0.0.1:8080/healthz | jq
   curl -fsS http://127.0.0.1:8080/healthz/ready | jq
   ```

4. **Upload, transcode, and play:**
   ```bash
   CREATE_RES=$(curl -fsS -X POST http://127.0.0.1:8080/v1/videos \
     -H "Content-Type: application/json" \
     -d '{"title":"smoke-test","filename":"sample.mp4"}')
   VIDEO_ID=$(echo "$CREATE_RES" | jq -r '.video_id')
   UPLOAD_PATH=$(echo "$CREATE_RES" | jq -r '.upload_url')

   curl -fsS -X PUT "http://127.0.0.1:8080${UPLOAD_PATH}" \
     -H "Content-Type: application/octet-stream" \
     --data-binary @./sample.mp4

   curl -fsS "http://127.0.0.1:8080/v1/videos/${VIDEO_ID}" | jq
   # Once status == "ready":
   # Browser: http://127.0.0.1:8080/watch/${VIDEO_ID}
   # HLS:     http://127.0.0.1:8080/streams/${VIDEO_ID}/master.m3u8
   ```
