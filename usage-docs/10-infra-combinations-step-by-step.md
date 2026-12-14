# 10 — All Infrastructure Combinations: Step-by-Step Deployment Guide (12 Topologies)

This guide gives **12 complete, step-by-step infrastructure combinations** ranging from zero-dependency single-node setups to multi-region CDN + GPU spot fleets, serverless scale-to-zero workers, Cloudflare R2 edge delivery, and air-gapped compliance deployments.

---

## Topology Decision Matrix

| # | Combination | Best For | Storage | DB & Queue | Workers | Edge / CDN |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1** | Local / Single-Node Dev | Prototyping, laptops | LocalFS | SQLite (`sql`) | Embedded (`all`) | Local HTTP |
| **2** | Docker Compose 3-Plane VM | Small teams, single VPS | MinIO / S3 / R2 | PostgreSQL (`sql`) | `stream-worker` container | Nginx TLS proxy |
| **3** | AWS ECS Fargate 3-Plane | Managed AWS, zero K8s | S3 (SSE-KMS) | RDS Postgres Multi-AZ | Fargate CPU (`ecs_task`) | ALB + optional CloudFront |
| **4** | Ultra-Low-Cost Edge Stack | Consumer apps, zero egress fee | Cloudflare R2 | Managed Postgres | Hetzner/EC2 CPU nodes | Cloudflare CDN + HMAC Worker |
| **5** | Global Multi-Region Playback | Geo-distributed viewers | S3 + Cross-Region Replication | RDS Primary + VPC Peering / Replica | Central `us-east-1` Workers | Multi-region `stream-playback` + CloudFront Prefix |
| **6** | High-Throughput K8s GPU Spot | 4K/VOD studios, high concurrency | S3 / R2 | CloudSQL / RDS Postgres | EKS Karpenter NVIDIA T4/L4 Spot | ALB / Envoy + CloudFront |
| **7** | Scale-to-Zero Serverless Workers | Spiky unpredictable ingest | S3 / GCS | Postgres | `worker-once` (`RunTask` / Cloud Run Jobs) | CDN / Presigned |
| **8** | External Microservice Queue Bridge | Custom ML/Python pipelines | S3 / R2 | Postgres + `redis_streams` / `http_bridge` | Custom HTTP/GPU workers | CDN / Playback Plane |
| **9** | Enterprise Multi-Tenant BYOS SaaS | B2B video APIs | Tenant BYOS (`s3`, `r2`, `gcs`, `azblob`) | Postgres + OIDC Cognito/Auth0 | Isolated worker pool | Per-profile `edge_delivery` |
| **10** | Compliance / Strict Gate Private VPC | Healthcare, fintech, internal TV | Private S3 (no CDN) | Private RDS + Vault/KMS HTTP | Private DB-less workers | Strict proxy (`direct_segment_uris=false`) |
| **11** | Hybrid On-Prem GPU + Cloud API | Existing GPU racks + cloud reach | S3 / R2 | Cloud Postgres | On-prem NVIDIA nodes via HTTPS | CloudFront / R2 |
| **12** | Canary & Load-Test / Benchmark Stack | Release gating, capacity sizing | S3 / MinIO | Postgres | Mixed CPU/GPU fleet | Prometheus + Grafana + `benchmark_transcode.py` |

---

## Combination 1: Single-Node Dev & Rapid Prototyping (`all` mode)

**Architecture:** One `stream-server` binary running API + Playback + Worker + SQLite + LocalFS.

### Step-by-Step Setup
1. **Generate a 32-byte encryption key and prepare config:**
   ```bash
   export STREAM_MASTER_KEY="$(openssl rand -hex 32)"
   cp stream.example.toml stream.toml
   ```
2. **Start unified server:**
   ```bash
   cargo run --release -p stream-server -- --config stream.toml --mode all
   ```
3. **Verify & smoke-test:**
   ```bash
   curl -fsS http://127.0.0.1:8080/healthz | jq
   # Studio UI: http://127.0.0.1:8080/
   # Admin UI:  http://127.0.0.1:8080/admin/
   ```

---

## Combination 2: Docker Compose 3-Plane VM / VPS (`stream-control-plane` + `playback` + `worker`)

**Architecture:** Single beefy VM (`c7i.2xlarge` or DigitalOcean/Hetzner host) running isolated non-root containers (`10001:10001`), read-only filesystems, shared PostgreSQL 16, MinIO/S3, and Nginx TLS termination.

### Step-by-Step Setup
1. **Provision PostgreSQL TLS certs (or point `STREAM_DATABASE__URL` at RDS) and export matching 32-byte secrets (must match across `control-plane` and `playback`):**
   ```bash
   mkdir -p certs && openssl req -x509 -nodes -newkey rsa:2048 -keyout certs/server.key \
     -out certs/server.crt -days 365 -subj '/CN=postgres' && chmod 600 certs/server.key && chown 70:70 certs/server.key
   export STREAM_MASTER_KEY="$(openssl rand -hex 32)"
   export STREAM_WORKER_CONTROL_TOKEN="$(openssl rand -hex 32)"
   export STREAM_AUTH__PLAYBACK_SIGNING_SECRET="$(openssl rand -hex 32)"
   export STREAM_ADMIN_BOOTSTRAP_TOKEN="$(openssl rand -hex 32)"
   # Enforce TLS Postgres in hardened Compose deployments:
   export STREAM_DATABASE_URL="postgres://stream:${STREAM_DB_PASSWORD}@postgres:5432/stream?sslmode=require"
   ```
2. **Launch the 3-plane hardened compose stack:**
   ```bash
   docker compose -f docker-compose.production.yml up -d
   ```
3. **Configure Nginx reverse proxy for single-domain TLS:**
   ```nginx
   server {
     listen 443 ssl http2;
     server_name video.example.com;

     location ~ ^/(streams/|watch/|v1/videos/[^/]+/abr-config$) {
       proxy_pass http://playback:8080;
     }
     location / {
       proxy_pass http://control-plane:8080;
     }
   }
   ```
4. **Scale workers independently:**
   ```bash
   docker compose -f docker-compose.production.yml up -d --scale worker=4
   ```

---

## Combination 3: AWS ECS Fargate 3-Plane + RDS PostgreSQL + Private S3

**Architecture:** `stream-control-plane` (2+ AZ Fargate) + `stream-playback` (2+ AZ Fargate) behind path-routed ALB + WAFv2; RDS PostgreSQL in private subnets; S3 with SSE-KMS + Block Public Access; DB-less `stream-worker` Fargate tasks (`awslogs`).

```mermaid
flowchart TB
  ALB["Public ALB + AWS WAFv2"]
  CP["ECS Fargate: stream-control-plane"]
  PB["ECS Fargate: stream-playback"]
  WK["ECS Fargate: stream-worker (--mode worker)"]
  RDS[("RDS PostgreSQL (Private Subnets)")]
  S3["Private S3 Bucket (SSE-KMS + CORS)"]

  ALB -->|"/v1/*, /"| CP
  ALB -->|"/streams/*, /watch/*"| PB
  CP --> RDS
  PB --> RDS
  WK -->|HTTPS Internal ALB / Service Connect| CP
  PB -. "presigned_get URLs" .-> S3
```

### Step-by-Step Setup
1. **Provision VPC, Secrets & Storage:**
   - Store `STREAM_MASTER_KEY` (64 hex chars), `STREAM_WORKER_CONTROL_TOKEN`, `STREAM_DATABASE__URL`, `STREAM_AUTH__PLAYBACK_SIGNING_SECRET`, and `STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN` in **AWS Secrets Manager**.
   - Create private S3 bucket with Block Public Access `ON`, `BucketOwnerEnforced`, `SSE-KMS`, 1-day `AbortIncompleteMultipartUpload` lifecycle rule, and CORS allowing `["GET","PUT","POST","HEAD"]` + `ExposeHeaders: ["ETag"]` for your UI origin.
2. **Create Least-Privilege IAM Task Roles:**
   - `control-plane-task-role`: `s3:GetObject`, `PutObject`, `DeleteObject`, `ListBucket`, `AbortMultipartUpload` + `kms:Encrypt/Decrypt/GenerateDataKey`.
   - `playback-task-role`: `s3:GetObject`, `ListBucket` + `kms:Decrypt` (needed so `stream-playback` signs valid `presigned_get` URLs!).
   - `worker-task-role`: zero S3/DB permissions required in HTTPS mode (`--mode worker`).
3. **Deploy ECS Services:**
   - `control-plane` image: `ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main`
   - `playback` image: `ghcr.io/ayushkumar0602/video-streaming-service-playback:main`
   - `worker` image: `ghcr.io/ayushkumar0602/video-streaming-service-worker:main` with `command: ["--mode", "worker"]` (do **not** repeat `"stream-worker"`).
   - Set `STREAM_STORAGE__EDGE_SIGNING_MODE=presigned_get`, `STREAM_AUTH__ALLOW_PUBLIC_STREAMS=false`, `STREAM_SECURITY__HARDENED=true`, `STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN=false`, `STREAM_SERVER__RATE_LIMIT_RPS=60`.
4. **Configure ALB Listener Rules:**
   - Rule priority 1: `/streams/*` (including `/streams/*/encryption.key`), `/watch/*`, `/v1/videos/*/abr-config` -> Playback Target Group
   - Default action: -> Control Plane Target Group (keep Admin ALB internal/VPN-protected when `public_expose_admin=false`).

---

## Combination 4: Ultra-Low-Cost Edge Stack (Cloudflare R2 + Cloudflare CDN HMAC + Zero Egress)

**Architecture:** Small Control Plane + Playback VMs (or Fly.io/ECS), Cloudflare R2 (`$0` egress fees!), Cloudflare Worker validating `?exp=<unix>&sig=<hex>` HMAC tokens at 300+ global edge PoPs.

### Step-by-Step Setup
1. **Configure Cloudflare R2 Storage Profile:**
   - Create an R2 bucket (`prod-r2`) and R2 S3 API Token (`AK` / `SK`).
   - Connect a custom domain (`https://cdn.example.com`) with Cloudflare Cache Everything rule on `/videos/*`.
2. **Generate 32-byte HMAC Secret & Push Policy:**
   ```bash
   export HMAC_SECRET="$(openssl rand -hex 32)"
   ```
   Configure `stream.toml` / `RuntimePolicy`:
   - `storage.backend = "s3"`, `storage.s3_endpoint = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"`, `s3_region = "auto"`, `public_base_url = "https://cdn.example.com"`.
   - `edge_delivery.edge_signing_mode = "cloudflare_hmac"`, `edge_hmac_secret = "$HMAC_SECRET"`, `abr_player.direct_segment_uris = true`.
3. **Deploy Cloudflare Worker Verifier on `cdn.example.com/videos/*`:**
   - Verify HMAC-SHA256 over the request path + `exp`, reject `now > exp` with `403`, and forward valid requests to the R2 origin so **100% of `.mp4`/`.m4s` segment egress costs `$0`**.

---

## Combination 5: Global Multi-Region Delivery (Central Control + Regional Playback + CloudFront Prefix)

**Architecture:** Central ingest/DB/GPU workers in `us-east-1`; regional `stream-playback` clusters in `us-east-1`, `eu-west-1`, and `ap-south-1` connected via VPC Peering / PrivateLink to read-only RDS or VPC-peered Postgres; Amazon CloudFront serving CMAF segments using **Cacheable Custom Prefix Signing (`cloudfront_prefix`)**.

### Step-by-Step Setup
1. **Set Non-Overlapping VPC CIDRs:** e.g. `10.10.0.0/16` (`us-east-1`), `10.20.0.0/16` (`ap-south-1`), `10.30.0.0/16` (`eu-west-1`), linked via inter-region VPC peering with standalone `aws_route` table entries and Postgres TLS (`?sslmode=require`).
2. **Configure Identical Key Material Across Regions:** Replicate `STREAM_MASTER_KEY`, `STREAM_AUTH__PLAYBACK_SIGNING_SECRET`, and CloudFront Key Pair PEM in Secrets Manager in every region; set `STREAM_DATABASE__ACQUIRE_TIMEOUT_SECS=15`.
3. **Enable CloudFront Origin Access Control (OAC) + `cloudfront_prefix` Signing:**
   - Upload CloudFront public key; set `edge_signing_mode = "cloudfront_prefix"`, `cloudfront_prefix_bucket_secs = 60`, `signed_url_ttl_secs = 300`, `public_base_url = "https://d123.cloudfront.net"`.
   - Result: Every viewer in the same 60-second window receives identical `Policy=...&Signature=...&Key-Pair-Id=...` URLs on `videos/{id}/cmaf/*`, delivering `>95%` CloudFront edge cache hit ratio globally!

---

## Combination 6: High-Throughput Kubernetes GPU Spot Transcoding + Distributed GOP DAG

**Architecture:** Amazon EKS / GKE with Control Plane + Playback on On-Demand nodes, Karpenter / Node Auto-Provisioner provisioning **NVIDIA L4/T4 Spot GPUs**, `distributed_chunking = true` splitting long 4K assets into parallel chunk encodes across the GPU pool.

### Step-by-Step Setup
1. **Generate 3-Plane EKS Manifest Starter:**
   ```bash
   streamctl blueprint three-plane-eks \
     --db postgres \
     --playback-image ghcr.io/ayushkumar0602/video-streaming-service-playback:main \
     -o ./eks-3plane.yaml
   ```
2. **Configure Worker Pod GPU Acceleration:**
   - Set `STREAM_TRANSCODER__ACCEL="nvenc"`, `STREAM_TRANSCODER__ENCODE_PRESET="veryfast"` (mapped internally to NVENC `p1..p7` — never write raw `p1..p7` in YAML!), `STREAM_TRANSCODER__MAX_CONCURRENT_JOBS="4"`.
   - Add NVIDIA device plugin (`nvidia.com/gpu: 1`) + fast NVMe `emptyDir` mounted at `/tmp/staging` (`STREAM_TRANSCODER__RAW_STAGING_DIR=/tmp/staging`).
3. **Enable Distributed GOP Chunk DAG (`streamstudio.io/v1alpha2`):**
   ```yaml
   api_version: streamstudio.io/v1alpha2
   kind: RuntimePolicy
   metadata:
     name: gpu-dag-policy
   spec:
     media_defaults:
       profiles: ["360p", "480p", "720p", "1080p", "2160p"]
       distributed_chunking: true
       distributed_split_min_secs: 180
   ```
4. **Autoscale via KEDA:** Scrape Control Plane `/metrics` (`stream_jobs_queued`) to scale worker Deployment `0 -> 50` pods automatically when `queued > 0`.

---

## Combination 7: Scale-to-Zero Serverless Burst Workers (`worker-once` + ECS / K8s Jobs)

**Architecture:** Idle transcoding cost is **$0/hour**. Whenever a video upload completes (or MaintenanceCoordinator reclaims a stale lease), `ComputeDispatchBridge` launches an ephemeral `stream-worker --mode worker-once --claim-next` container that encodes 1 job and exits `0`.

### Step-by-Step Setup
1. **Run `stream-control-plane`** (or `stream-server --mode api`) with IAM permissions for `ecs:RunTask` (or K8s `batch/v1` Job creation).
2. **Apply `DispatchPolicy` Manifest:**
   ```yaml
   api_version: streamstudio.io/v1alpha1
   kind: DispatchPolicy
   metadata:
     name: serverless-ecs-burst
   spec:
     topology: ecs
     worker_executor: ecs_task
     accel: cpu
     max_concurrent_jobs: 1
     ecs_cluster: vss-media-cluster
     ecs_task_definition: vss-worker-once:1
     ecs_region: us-east-1
     ecs_launch_type: FARGATE
     ecs_subnets: ["subnet-priv-1", "subnet-priv-2"]
     ecs_security_groups: ["sg-worker"]
     ecs_assign_public_ip: false
   ```
3. **Configure Worker Task Definition Command:** Pass `command: ["--mode", "worker-once", "--claim-next"]` + `STREAM_CONTROL_PLANE_URL` + `STREAM_WORKER_CONTROL_TOKEN`.

---

## Combination 8: Event-Driven External Pipeline (`redis_streams` / `http_bridge` + Custom Workers)

**Architecture:** Decouple wakeups via Redis Streams (`rediss://`) or AWS SQS/EventBridge HTTP bridges (`http_bridge`), and run custom Python/Go/AI video pipelines speaking HTTPS to `/v1/internal/workers/jobs/*`.

### Step-by-Step Setup
1. **Enable Redis Streams Wakeups on Control Plane & Workers:**
   ```bash
   export STREAM_QUEUE__BACKEND="redis_streams"
   export STREAM_QUEUE__REDIS_URL="rediss://:PASSWORD@redis.internal:6379"
   export STREAM_QUEUE__REDIS_STREAM_KEY="stream:transcode:jobs"
   export STREAM_QUEUE__REDIS_CONSUMER_GROUP="stream-workers"
   ```
   *(SQL CAS leases remain authoritative so duplicate Redis redeliveries still fail closed with `409 Conflict`.)*
2. **Integrate Custom Workers Against Exact Contract:** See [08 — Custom Worker Plane](./08-custom-worker-plane-and-three-plane-architecture.md) for the full loop:
   - Pass `"lease_secs": 120` + `"worker_id"` on **every** `/heartbeat` call (omitting `lease_secs` shrinks leases to `5s`!).
   - Use `targets[].put_url` on `/presign-uploads` and strict `Codec` enum (`"h264"` | `"av1"`) on `/complete`.

---

## Combination 9: Multi-Tenant Enterprise SaaS (Cognito/Auth0 OIDC + Per-Tenant Quotas + BYOS)

**Architecture:** Multiple B2B customers share one Control/Playback platform while bringing their own S3/R2/GCS/Azure buckets (`BYOS`) and strict tenant resource caps.

### Step-by-Step Setup
1. **Configure OIDC Auth:**
   - Set `STREAM_AUTH__MODE="oidc"`, `OIDC_JWKS_URI`, `JWT_ISSUER`, `JWT_AUDIENCE`, and `OIDC_TENANT_CLAIM="custom:tenant_id"` (Cognito) or `"org_id"` (Auth0).
   - Emit `"roles": ["uploader"]` (or `"viewer"`) in JWT claims; reserve `admin_bootstrap_token` or internal `api_key` for cluster ops.
2. **Set Wildcard + Per-Tenant Quotas (`streamstudio.io/v1alpha2`):**
   - `PUT /v1/admin/quotas/*` with sensible defaults (`max_concurrent_uploads: 5`, `max_active_jobs: 4`, `max_source_pixels: 8294400`).
   - Override enterprise tenants via `PUT /v1/admin/quotas/acme-corp`.
3. **Register Tenant BYOS Buckets:**
   - Tenants upload/patch their own credentials via `PUT /v1/storage/profiles/{id}` (`tenant_id` enforced server-side) and run `POST /v1/storage/profiles/{id}/verify-playback` to validate browser CORS before going live.

---

## Combination 10: High-Security Compliance / Private VPC Stack (Strict Proxy Gate + KMS HTTP)

**Architecture:** Internal enterprise portal, zero public internet exposure, Vault Transit / AWS KMS external envelope encryption, `aes128` encryption, and **Strict Per-Chunk Gate** (`direct_segment_uris = false`).

### Step-by-Step Setup
1. **Isolate Network & Admin Listener:**
   - Run ALBs `internal = true` over WireGuard / AWS Client VPN.
   - Set `STREAM_SECURITY__ADMIN_LISTEN_ADDR="127.0.0.1:9090"`, `STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN=false`, `STREAM_SECURITY__HARDENED=true`, `STREAM_AUTH__ALLOW_PUBLIC_STREAMS=false`.
2. **Configure External KMS (`aws_kms_http` or `vault_transit`) Identically on Control Plane & Playback:**
   ```toml
   [kms]
   provider = "vault_transit"
   endpoint = "https://vault.internal:8200"
   key_id = "vss-master"
   vault_mount = "transit"
   ```
3. **Enforce Strict Per-Chunk Revocation & AES-128:**
   - Set `media_defaults.encryption_mode = "aes128"` and `abr_player.direct_segment_uris = false`.
   - Every chunk request and `#EXT-X-KEY` fetch is gated live through `stream-playback` / `stream-control-plane` (`playback-session` HttpOnly `Secure` cookie), enabling immediate mid-playback access revocation.

---

## Combination 11: Hybrid Cloud (Cloud Control Plane + On-Prem Bare-Metal GPU Rack)

**Architecture:** Control Plane, Postgres, and CloudFront run cleanly in AWS/GCP (`$20–50/mo`), while heavy H.264/AV1 transcoding runs on owned on-premises RTX 4090 / L40S machines behind NAT using outbound HTTPS only!

### Step-by-Step Setup
1. **Cloud Side:** Expose `/v1/internal/workers/*` on Control Plane over HTTPS protected by `STREAM_WORKER_CONTROL_TOKEN` (optionally mTLS client cert at the edge proxy).
2. **On-Prem GPU Box (`nvidia-container-toolkit`):**
   ```bash
   docker run -d --gpus all --restart unless-stopped \
     -e STREAM_CONTROL_PLANE_URL="https://cp.example.com" \
     -e STREAM_WORKER_CONTROL_TOKEN="$WORKER_TOKEN" \
     -e STREAM_TRANSCODER__ACCEL="nvenc" \
     -e STREAM_TRANSCODER__MAX_CONCURRENT_JOBS="6" \
     -e STREAM_WORKER__EXECUTOR_KIND="onprem-rtx4090" \
     -v /nvme/vss-staging:/tmp/staging \
     -e STREAM_TRANSCODER__RAW_STAGING_DIR="/tmp/staging" \
     ghcr.io/ayushkumar0602/video-streaming-service-worker:main \
     --mode worker
   ```
3. Zero inbound ports needed on-prem; zero Postgres/S3 credentials leave the cloud!

---

## Combination 12: Continuous Canary, Benchmarking & Production Load-Test Stack

**Architecture:** Dedicated staging twin running alongside Prometheus, Grafana, and automated benchmark scripts to validate image releases, spot instances, and CDN cache hit ratios prior to rollout.

### Step-by-Step Setup
1. **Run Local + API Empirical Benchmarks:**
   ```bash
   # Verify host toolchain + filtergraph matrix
   python3 scripts/benchmark_transcode.py --mode dry-run

   # Measure single-worker local CMAF encode throughput
   python3 scripts/benchmark_transcode.py --mode local --duration-secs 30 --encoder auto --preset veryfast

   # Measure full end-to-end API ingest -> worker transcode -> playback latency
   python3 scripts/benchmark_transcode.py --mode api --api-url https://staging-api.example.com --duration-secs 30
   ```
2. **Run Continuous Traffic Simulation & Watch Alerts:**
   - Poll `GET /metrics` (optional Bearer via `STREAM_OBSERVABILITY__METRICS_AUTH_TOKEN`): watch `stream_http_requests_total`, `stream_manifest_singleflight_coalesced_total`, `stream_cache_lookups_total`, and `stream_transcode_*`.
   - Use immutable digest/SHA tags (`:sha-<commit>`) + `streamctl diff -f cluster.yaml --exit-code` in CI before rolling ECS/EKS services.
