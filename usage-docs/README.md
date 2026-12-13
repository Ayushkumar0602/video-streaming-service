# Video Streaming Service — Developer, Architecture & Production Docs (`usage-docs`)

Welcome to the complete engineering guide for **Video Streaming Service** (`stream-control-plane`, `stream-playback`, `stream-worker`, unified `stream-server`, and `streamctl`).

Whether you are integrating this service into an application for the first time, picking a cloud/orchestrator topology (**AWS ECS, Kubernetes EKS/GKE/AKS, Docker Compose/VMs, Cloudflare R2, GPU Spot fleets, Serverless `worker-once`, or On-Prem Hybrid**), or scaling to high concurrent traffic, follow the stage-by-stage roadmap below. Route coverage and configuration parity are mechanically checked in CI via [`scripts/verify_docs_parity.py`](../scripts/verify_docs_parity.py).

---

## Official Prebuilt GitHub Container Images (`ghcr.io`)

Repository: **<https://github.com/Ayushkumar0602/video-streaming-service>** (`linux/amd64` + `linux/arm64`, non-root `10001:10001`):

| Target | GitHub Packages Link | Pull Image |
| :--- | :--- | :--- |
| **`control-plane`** | <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-control-plane> | `ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main` |
| **`playback`** | <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-playback> | `ghcr.io/ayushkumar0602/video-streaming-service-playback:main` |
| **`worker`** | <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-worker> | `ghcr.io/ayushkumar0602/video-streaming-service-worker:main` |
| **`all-in-one`** | <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-all-in-one> | `ghcr.io/ayushkumar0602/video-streaming-service-all-in-one:main` |

---

## Documentation Folder Roadmap (Read in Order)

### Stage 1 — Start Here: Prerequisites, Postgres & Step-by-Step Execution
| Guide | Purpose |
| :--- | :--- |
| **[00 — Prerequisites, Images, PostgreSQL & Execution Flow](./00-prerequisites-postgres-and-quickstart.md)** | **New developer starting point:** All GHCR image specs, key/secret generation (`STREAM_MASTER_KEY` exact 32-byte rules), complete PostgreSQL setup + all 18 tables + `psql` debugging/backup commands, and Step 1 → Step 8 deployment order. |
| **[01 — Configuration, Env Vars & Deployment Modes](./01-configuration-and-deployment.md)** | `stream.toml`, `STREAM_*__` env precedence, production env matrices for Control Plane / Playback / Workers, `[kms]`, `[queue]`, `[security]`, S3 IAM Role vs static key nuances, and `[transcoder]` knobs. |

### Stage 2 — Choose Your Infrastructure & Copy-Paste Manifests
| Guide | Purpose |
| :--- | :--- |
| **[10 — All 12 Infrastructure Combinations (Step-by-Step)](./10-infra-combinations-step-by-step.md)** | Step-by-step topologies for Local MVP, Docker Compose VM, AWS ECS Fargate, Cloudflare R2 Zero-Egress Edge, Multi-Region CloudFront Prefix, K8s EKS GPU Spot + KEDA, Serverless `worker-once`, Redis Streams/HTTP Bridge, BYOS Enterprise SaaS, Compliance Strict Gate, On-Prem Hybrid GPUs, and Canary Benchmarking. |
| **[12 — Demo Manifests & Copy-Paste Infra Packs](./12-demo-manifests-and-infra-packs.md)** | Copy-paste `cluster.yaml` (`streamstudio.io/v1alpha2`), full Kubernetes 3-plane YAML + Ingress routing, AWS ECS Task Definitions + IAM + S3 CORS JSON, and Docker Compose Nginx setup. |
| **[06 — Declarative Manifests & `streamctl` CLI](./06-declarative-manifests-and-streamctl.md)** | Full YAML schemas (`DeploymentManifest`, `RuntimePolicy`, `DispatchPolicy`, `StorageProfile`, `TenantQuota`, `PlaybackPlane`, `DistributedTranscode`), blueprint export, and `streamctl` reference. |
| **[05 — Storage Profiles & Multi-Cloud BYOS](./05-storage-profiles-and-byos.md)** | Cloud storage setup (`s3`, `r2`, `gcs`, `azblob`), tenant BYOS profiles, `PATCH .../settings`, live Put/Get/Delete probes, and `verify-playback` CORS verification. |

### Stage 3 — Application Integration (Ingest, Auth & Private Playback)
| Guide | Purpose |
| :--- | :--- |
| **[11 — Demo End-to-End Application Integration Guide](./11-demo-e2e-app-and-integration-guide.md)** | Step-by-step software engineer integration: bootstrapping quotas, OIDC vs BFF `sk_live_...` keys, TypeScript direct-to-S3/TUS browser uploader, Node.js webhook verifier, and `hls.js` private player. |
| **[02 — Upload & Video Ingestion API](./02-upload-and-ingest-api.md)** | `POST /v1/videos`, **Four Supported Upload Flows** (Single `PUT`, `TUS` resumable `PATCH`, direct `presigned` PUT, `multipart_presigned`), progress updates, `video_id` vs `id` schemas, `Idempotency-Key` rules, and webhooks. |
| **[03 — Streaming Playback, CDN & Edge Signing](./03-streaming-playback-and-cdn.md)** | Playback routes (`/streams/{id}/*` including `/streams/*/encryption.key`, `/watch/{id}`, `abr-config`), 3-plane ALB/Nginx routing to `stream-playback`, `EdgeSigningMode` (`cloudfront_prefix`, `presigned_get`, HMAC), and AES-128 encryption. |
| **[04 — Authentication, RBAC & Multi-Tenancy](./04-auth-rbac-and-multi-tenancy.md)** | Auth modes (`disabled`, `api_key`, `jwt`, `oidc`), Cognito/OIDC claim rules, scoped RBAC keys, `TenantQuota` ceilings, and `security.hardened` guards. |

### Stage 4 — System Design, Scaling & Custom Workers
| Guide | Purpose |
| :--- | :--- |
| **[09 — System Design: Scaling to High Concurrency](./09-system-design-scalable-video-platform.md)** | 10 detailed architectural components: ingress plane isolation, zero-proxy ingest, DB/NOTIFY cache invalidation, RBAC/quotas, KMS, queue sweeps, GPU/CPU sizing, GOP DAG chunking, zero-hop CDN caching, and SLO monitoring. |
| **[08 — 3-Plane Architecture & Custom Worker Protocol](./08-custom-worker-plane-and-three-plane-architecture.md)** | Exact `serde`-verified `/v1/internal/workers/jobs/*` schemas (`/claim`, `/heartbeat` `lease_secs` warning, `/presign-uploads`, `/fanout`, `/chunk-complete`, `/complete`), distributed GOP chunk DAG, CUDA/QSV/VAAPI pipelines, and Python custom worker loop. |
| **[07 — Operations, Admin UI & Production Test Runbook](./07-operations-workers-ui-and-production-test-runbook.md)** | Health/metrics probes, `/v1/admin/*` operational endpoints, Admin Web UI (`/admin/`), Studio JWT banner, `scripts/benchmark_transcode.py`, and load-test checklist. |

---

## 5-Minute Local Quickstart (Single-Binary Dev Mode)

1. **Generate a 32-byte master encryption key** *(must be exact 64 hex chars or 32-byte standard base64 — arbitrary 64-char passwords fail with `must decode to exactly 32 bytes`)*:
   ```bash
   export STREAM_MASTER_KEY="$(openssl rand -hex 32)"
   ```

2. **Copy example config & start all planes in one process (`all` mode):**
   ```bash
   cp stream.example.toml stream.toml
   cargo run --release -p stream-server -- --config stream.toml --mode all
   ```
   Verify health:
   ```bash
   curl -fsS http://127.0.0.1:8080/healthz | jq
   curl -fsS http://127.0.0.1:8080/healthz/ready | jq
   ```

3. **Upload, transcode, and play** *(note `POST /v1/videos` returns `video_id`, while `GET /v1/videos` returns `id`)*:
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
