# Video Streaming Service

[![Animated project video preview](./project-video-preview.gif)](./Untitled_design_under_4MB.mp4)

[▶ Open the full video with sound](https://canva.link/27bs2ou5ldewb56)



[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-2021-orange.svg)](Cargo.toml)
[![GHCR Images](https://img.shields.io/badge/containers-GHCR-181717.svg)](https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container)

A production-oriented, self-hosted video platform for ingest, adaptive transcoding, secure playback, and scalable media delivery. Video Streaming Service separates infrastructure responsibilities across three independent planes:

- **Control Plane** — ingest APIs, authentication and RBAC, tenant quotas, storage profiles, worker coordination, declarative GitOps, administrative UI, and PostgreSQL migrations.
- **Playback Plane** — HLS and MPEG-DASH delivery, playback authorization, manifest caching, AES-128 key delivery, ABR configuration, and direct CDN/object-storage delivery.
- **Worker Plane** — media inspection, CPU/GPU transcoding, CMAF packaging, thumbnails, distributed chunk processing, and serverless or DB-less execution.

The service can run as a single all-in-one process for development or as distributed containers for ECS, Kubernetes, virtual machines, cloud-native storage, and GPU worker fleets.

> [Live documentation](https://service-documentatio-2aj4.bolt.host/) · [GitHub Packages](https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container) · [Repository documentation](usage-docs/README.md)

## Highlights

- Direct-to-object-storage upload with presigned PUT, resumable TUS, and multipart presigned uploads
- Adaptive HLS and MPEG-DASH packaging with CMAF/fMP4 output
- Three deployable binaries plus an all-in-one development server
- PostgreSQL 14–16 and SQLite support
- AWS S3, Cloudflare R2, Google Cloud Storage, Azure Blob Storage, MinIO, and local filesystem storage
- OIDC, JWT, API-key, and disabled authentication modes
- Tenant isolation, role-based access control, quotas, and encrypted storage credentials
- CPU and hardware-accelerated transcoding with NVIDIA NVENC, Intel QSV, Linux VAAPI, and macOS VideoToolbox
- Distributed split → chunk → stitch transcoding for long or 4K assets
- CloudFront, Cloudflare HMAC, presigned URLs, private cookies, and signed playback tokens
- PostgreSQL schema migrations, maintenance coordination, webhook outbox, deletion queues, and job leases
- Built-in Studio UI, Administration UI, Prometheus metrics, health checks, and OpenTelemetry tracing
- Declarative GitOps resources and an operational `streamctl` CLI
- Linux `amd64` and `arm64` container images running as non-root UID/GID `10001:10001`

## Architecture

```mermaid
flowchart LR
    Client[Web and mobile clients]
    LB[Ingress / load balancer]
    CP[Control Plane]
    PB[Playback Plane]
    PG[(PostgreSQL)]
    OBJ[(Object storage)]
    CDN[CDN edge]
    WK[CPU or GPU worker fleet]

    Client --> LB
    LB -->|Upload and admin routes| CP
    LB -->|Streams and watch routes| PB
    CP --> PG
    PB --> PG
    CP --> OBJ
    WK --> CP
    WK --> OBJ
    PB --> CDN
    CDN --> OBJ
    Client -->|Manifests and direct segments| PB
    Client -->|Byte-range GET| CDN
```

The default ingress split is:

| Route | Plane |
| --- | --- |
| `/streams/*/encryption.key` | Playback Plane |
| `/streams/*`, `/watch/*`, `/v1/videos/*/abr-config` | Playback Plane |
| `/v1/videos*`, `/v1/uploads*`, `/v1/storage*`, `/admin/*`, `/v1/admin/*`, `/v1/internal/workers/*` | Control Plane |

## Prebuilt Container Images

The official images support `linux/amd64` and `linux/arm64`:

| Image | GHCR package | Use |
| --- | --- | --- |
| Control Plane | [`video-streaming-service-control-plane`](https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-control-plane) | APIs, Studio, Admin UI and cluster coordination |
| Playback | [`video-streaming-service-playback`](https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-playback) | HLS/DASH manifests and segment delivery |
| Worker | [`video-streaming-service-worker`](https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-worker) | FFmpeg, FFprobe, Shaka packaging, and GPU operations |
| All-in-one | [`video-streaming-service-all-in-one`](https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container/video-streaming-service-all-in-one) | Single-node development and MVP deployment |

```bash
# Pull immutable multi-architecture images
docker pull ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main
docker pull ghcr.io/ayushkumar0602/video-streaming-service-playback:main
docker pull ghcr.io/ayushkumar0602/video-streaming-service-worker:main
docker pull ghcr.io/ayushkumar0602/video-streaming-service-all-in-one:main
```

Pin a release tag or `sha-<commit>` digest for reproducible production deployments.

> Container entrypoints are baked into the images. Pass CLI flags only. For example, use `--mode worker` rather than `stream-worker --mode worker` as a container command or argument.

## Quick Start

### Prerequisites

- Rust toolchain 1.75+
- Docker and Docker Compose
- FFmpeg and FFprobe
- Optional: PostgreSQL 14–16, Redis 7, and Shaka Packager

### Docker Compose

```bash
docker compose up --build
```

The local stack provides:

- **Studio and API:** <http://localhost:8080>
- **Health endpoint:** <http://localhost:8080/healthz>
- **Ready endpoint:** <http://localhost:8080/healthz/ready>
- **Admin UI:** <http://localhost:8080/admin/>
- **Metrics:** <http://localhost:8080/metrics>

### Native Development

```bash
# Generate a 32-byte master key (64 hexadecimal characters)
export STREAM_MASTER_KEY="$(openssl rand -hex 32)"

cp stream.example.toml stream.toml
cargo run --release -p stream-server -- --config stream.toml --mode all
```

Open <http://127.0.0.1:8080/> for the Studio UI.

## Production Deployment

For production, deploy the three planes independently and boot the Control Plane before the Playback or Worker planes.

```mermaid
sequenceDiagram
    participant C as Client
    participant CP as Control Plane
    participant PB as Playback Plane
    participant W as Worker
    participant S as Object Storage

    C->>CP: Initialize upload
    CP-->>C: Upload coordinates
    C->>S: Direct PUT or multipart upload
    C->>CP: Complete upload
    CP->>W: Claim queued job
    W->>S: Fetch source and upload CMAF outputs
    W->>CP: Report progress and complete job
    C->>PB: Fetch HLS/DASH manifest
    PB-->>C: Signed segment URLs
    C->>S: Fetch media segments directly
```

### Required Secrets

```bash
export STREAM_MASTER_KEY="$(openssl rand -hex 32)"
export STREAM_WORKER_CONTROL_TOKEN="$(openssl rand -hex 32)"
export STREAM_AUTH__PLAYBACK_SIGNING_SECRET="$(openssl rand -hex 32)"
export STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN="$(openssl rand -hex 24)"
```

The master key must decode to exactly 32 bytes. It accepts 64 hexadecimal characters or standard Base64 encoding of 32 bytes.

### Example Control Plane

```bash
stream-control-plane --config stream.toml
```

### Example Playback Plane

```bash
stream-playback --config stream.toml
```

### Example DB-less Worker

```bash
stream-worker --mode worker \
  --control-plane-url https://api.example.com \
  --control-token "$STREAM_WORKER_CONTROL_TOKEN"
```

Container equivalent:

```bash
docker run --rm \
  -e STREAM_CONTROL_PLANE_URL=https://api.example.com \
  -e STREAM_WORKER_CONTROL_TOKEN="$STREAM_WORKER_CONTROL_TOKEN" \
  ghcr.io/ayushkumar0602/video-streaming-service-worker:main \
  --mode worker
```

Do not provide database credentials or the master encryption key to remote worker containers. `stream-worker` receives scoped source and output URLs through the authenticated Control Plane API.

## API at a Glance

| Operation | Endpoint |
| --- | --- |
| Initialize video and upload | `POST /v1/videos` |
| Complete direct or multipart upload | `POST /v1/uploads/{upload_id}/complete` |
| Progress, TUS, and resumable uploads | `/v1/uploads/*` |
| List or inspect videos | `GET /v1/videos`, `GET /v1/videos/{id}` |
| Delete video | `DELETE /v1/videos/{id}` |
| HLS master playlist | `GET /streams/{id}/master.m3u8` |
| MPEG-DASH manifest | `GET /streams/{id}/manifest.mpd` |
| Private playback cookie | `POST /v1/videos/{id}/playback-session` |
| ABR player configuration | `GET /v1/videos/{id}/abr-config` |
| Cluster administration | `/v1/admin/*` |
| Worker control contract | `/v1/internal/workers/*` |
| Health and metrics | `/healthz/*`, `/metrics` |

## Configuration

Configuration precedence is:

1. Built-in defaults
2. TOML file
3. `STREAM_` environment variables
4. Explicit CLI flags

Nested TOML sections use `__` in environment variable names:

```bash
export STREAM_SERVER__PORT=8080
export STREAM_SERVER__RATE_LIMIT_RPS=60
export STREAM_DATABASE__URL='postgres://stream_app:password@pg.example.com:5432/video_streaming?sslmode=require'
export STREAM_STORAGE__BACKEND=s3
export STREAM_STORAGE__S3_BUCKET=prod-media
export STREAM_STORAGE__S3_REGION=us-east-1
export STREAM_AUTH__MODE=oidc
export STREAM_SECURITY__HARDENED=true
export STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN=false
export STREAM_SECURITY__ADMIN_LISTEN_ADDR=127.0.0.1:9090
export STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN="$(openssl rand -hex 32)"
export STREAM_MASTER_KEY="$(openssl rand -hex 32)"
```

> Under `STREAM_SECURITY__HARDENED=true`, startup fails closed unless admin routes are removed from the public port (`STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN=false` with `STREAM_SECURITY__ADMIN_LISTEN_ADDR`), PostgreSQL uses `?sslmode=require|verify-ca|verify-full`, rate limiting is non-zero (`STREAM_SERVER__RATE_LIMIT_RPS > 0`), and `STREAM_MASTER_KEY` or `[kms]` is configured.

See [Configuration and Deployment](usage-docs/01-configuration-and-deployment.md) for the complete option matrix.

## Infrastructure Topologies

The repository documentation includes copy-paste guidance for:

- Local SQLite and all-in-one deployment
- Docker Compose and hardened production VM deployments
- AWS ECS Fargate, RDS, S3, ALB, and CloudFront
- Cloudflare R2 and HMAC edge authorization
- EKS/GKE/AKS, GPU nodes, spot fleets, and KEDA
- Karpenter/GPU autoscaling and distributed GOP transcoding
- Scale-to-zero ECS, Kubernetes, and `worker-once` jobs
- Redis Streams and external HTTP worker bridges
- Multi-tenant BYOS SaaS environments
- Private VPC and strict chunk-gating deployments
- Hybrid cloud control planes with on-premises GPU workers

See [Infrastructure Combinations](usage-docs/10-infra-combinations-step-by-step.md), [Deployment Manifests](usage-docs/12-demo-manifests-and-infra-packs.md), and [System Design](usage-docs/09-system-design-scalable-video-platform.md).

## Development and Testing

```bash
# Run workspace tests
cargo test --workspace -- --test-threads=2

# Run Rust lint checks
cargo clippy --workspace --all-targets -- -D warnings

# Check documentation route/configuration parity
python3 -B usage-docs/../scripts/verify_docs_parity.py --self-test
python3 -B scripts/verify_docs_parity.py

# Check JavaScript syntax and UI tests
find web -type f \( -name '*.js' -o -name '*.mjs' \) -print0 | xargs -0 -n1 node --check
node --test scripts/check_admin_ui.mjs web/*.test.mjs web/admin/js/*.test.mjs

# Run a local benchmark
python3 -B scripts/benchmark_transcode.py --mode local \
  --duration-secs 30 --encoder cpu --preset veryfast
```

Additional validation commands are maintained in [Operations and Production Test Runbook](usage-docs/07-operations-workers-ui-and-production-test-runbook.md).

## Documentation

The canonical guides are organized in [`usage-docs/`](usage-docs/):

1. [Prerequisites and PostgreSQL](usage-docs/00-prerequisites-postgres-and-quickstart.md)
2. [Configuration and deployment](usage-docs/01-configuration-and-deployment.md)
3. [Upload and ingest API](usage-docs/02-upload-and-ingest-api.md)
4. [Streaming, CDN, and playback](usage-docs/03-streaming-playback-and-cdn.md)
5. [Authentication and RBAC](usage-docs/04-auth-rbac-and-multi-tenancy.md)
6. [Storage profiles and BYOS](usage-docs/05-storage-profiles-and-byos.md)
7. [Declarative manifests and `streamctl`](usage-docs/06-declarative-manifests-and-streamctl.md)
8. [Operations and production testing](usage-docs/07-operations-workers-ui-and-production-test-runbook.md)
9. [Custom workers and three-plane architecture](usage-docs/08-custom-worker-plane-and-three-plane-architecture.md)
10. [Scalable system design](usage-docs/09-system-design-scalable-video-platform.md)
11. [End-to-end application integration](usage-docs/11-demo-e2e-app-and-integration-guide.md)
12. [Deployment manifest packs](usage-docs/12-demo-manifests-and-infra-packs.md)

## Security

Please do not open public issues for sensitive vulnerabilities.

- Use strong, isolated secrets for master-key encryption, worker control, playback signing, webhooks, and JWT validation.
- Never commit database URLs, cloud credentials, private keys, or API keys.
- Restrict `/admin/*` and `/v1/admin/*` to a private listener or identity-controlled ingress.
- In production, enable hardened mode, explicit CORS origins, protected admin routes, and rate limits.
- Pin container images and replace `:main` with release tags or immutable commit SHAs in production.
- Revoke and rotate credentials immediately if exposure is suspected.

For security-sensitive reports, contact the repository owner through the profile listed in this repository.

## Contributing

Contributions are welcome.

1. Fork the repository.
2. Create a focused feature branch.
3. Follow existing Rust formatting and lint conventions.
4. Add or update tests and documentation for behavior changes.
5. Run workspace tests and documentation parity checks.
6. Open a pull request with a clear problem statement and verification notes.

Before submitting infrastructure or security changes, include the deployment topology and validation steps used locally or in a test environment.

## License

This project is licensed under the [MIT License](LICENSE).

## Maintainer

Created and maintained by [Ayushkumar0602](https://github.com/Ayushkumar0602).
