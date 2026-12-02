# Video Streaming Service — Usage & Production Reference (`usage-docs`)

Welcome to the complete operator, developer, and integrator documentation for the **Video Streaming Service** (`stream-server` + `streamctl` + Admin Control Plane).

This directory covers every configuration knob, API endpoint, authentication boundary, storage integration, declarative manifest schema, CLI command, and operational workflow—marked clearly with **Required** vs **Optional**, **Types**, **Defaults**, **Valid Ranges**, and copy-paste examples so you can run real production and load traffic confidently.

---

## Documentation Index

| Document | Scope Covered |
| :--- | :--- |
| [01-configuration-and-deployment.md](./01-configuration-and-deployment.md) | `stream.toml`, `STREAM_*` environment variables, standalone secrets (`STREAM_MASTER_KEY`, AWS/S3 keys), `stream-server` CLI flags, and server topologies (`all`, `api`, `worker`, `worker-once`, `worker-http`). |
| [02-upload-and-ingest-api.md](./02-upload-and-ingest-api.md) | Video creation (`POST /v1/videos`), all 3 upload paths (**TUS resumable**, **direct presigned PUT**, **multipart presigned**), upload resumption, pagination (`GET /v1/videos`), deletion, and webhooks. |
| [03-streaming-playback-and-cdn.md](./03-streaming-playback-and-cdn.md) | Playback routes (`/streams/{id}/*`, `/watch/{id}`, `/v1/videos/{id}/abr-config`), **`direct_segment_uris` zero-hop delivery**, `EdgeSigningMode` (`cloudfront_prefix`, `cloudfront_signed_url`, `cloudflare_hmac`, `presigned_get`, `none`), AES-128 key delivery, caching, and ABR ladders (`360p`–`2160p`). |
| [04-auth-rbac-and-multi-tenancy.md](./04-auth-rbac-and-multi-tenancy.md) | Auth modes (`disabled`, `api_key`, `jwt`, `oidc`), API keys & RBAC roles, signed `?token=` URLs, tenant isolation, isolated admin listener (`admin_listen_addr`), and `security.hardened`. |
| [05-storage-profiles-and-byos.md](./05-storage-profiles-and-byos.md) | Multi-cloud & tenant BYOS storage profiles (`r2`, `s3`, `gcs`, `azblob`), per-profile `upload_mode`, `edge_delivery`, `signed_url_ttl_secs`, `delete_raw_after_ready`, `PATCH .../settings`, and CORS playback verification. |
| [06-declarative-manifests-and-streamctl.md](./06-declarative-manifests-and-streamctl.md) | GitOps YAML schemas (`DeploymentManifest`, `RuntimePolicy`, `DispatchPolicy`, `StorageProfile`), `/v1/admin/manifest*`, `/v1/admin/blueprints/*`, and the full `streamctl` CLI reference. |
| [07-operations-workers-ui-and-production-test-runbook.md](./07-operations-workers-ui-and-production-test-runbook.md) | Health probes, Prometheus `/metrics`, `/v1/admin/overview`, jobs retry/cancel watchdog, remote worker callbacks, Admin Web UI (`/admin/`), and the **Real Production Traffic Test Runbook**. |

---

## 5-Minute Local Quickstart (Before Production Traffic)

1. **Generate a 32-byte master encryption key (recommended for storage secrets & AES-128 keys):**
   ```bash
   export STREAM_MASTER_KEY="$(openssl rand -hex 32)"
   ```

2. **Copy or customize configuration:**
   ```bash
   cp stream.example.toml stream.toml
   ```

3. **Start the server (`all` mode runs API + embedded FFmpeg worker):**
   ```bash
   cargo run --release -p stream-server -- --config stream.toml --mode all
   ```
   Verify health:
   ```bash
   curl -fsS http://127.0.0.1:8080/healthz | jq
   curl -fsS http://127.0.0.1:8080/healthz/ready | jq
   ```

4. **Upload a test MP4 using single-request PUT or TUS, poll until `ready`, and play:**
   ```bash
   # Create video session
   CREATE_RES=$(curl -fsS -X POST http://127.0.0.1:8080/v1/videos \
     -H "Content-Type: application/json" \
     -d '{"title":"smoke-test","filename":"sample.mp4"}')
   VIDEO_ID=$(echo "$CREATE_RES" | jq -r '.video_id')
   UPLOAD_PATH=$(echo "$CREATE_RES" | jq -r '.upload_url')

   # Upload raw file (single PUT convenience endpoint)
   curl -fsS -X PUT "http://127.0.0.1:8080${UPLOAD_PATH}" \
     -H "Content-Type: application/octet-stream" \
     --data-binary @./sample.mp4

   # Check status / playback URLs
   curl -fsS "http://127.0.0.1:8080/v1/videos/${VIDEO_ID}" | jq
   # Once status == "ready", play:
   # Browser: http://127.0.0.1:8080/watch/${VIDEO_ID}
   # HLS:     http://127.0.0.1:8080/streams/${VIDEO_ID}/master.m3u8
   ```
