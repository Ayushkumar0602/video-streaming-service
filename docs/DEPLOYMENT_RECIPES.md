# Deployment Recipes — Vendor-Independent Multi-Infra Guide

> **Status: HISTORICAL RECIPES — SUPERSEDED (2026-12-02).** These early 2-plane (`api` + `worker`) recipes predate the dedicated **3-plane split** (`stream-control-plane`, `stream-playback`, `stream-worker`), `three-plane-ecs` / `three-plane-eks` / `three-plane-compose` / `external-custom-worker` blueprints, `streamstudio.io/v1alpha2`, and hardened `docker-compose.production.yml`. Any sizing/cost assumptions in these recipes are **illustrative estimates only**; measure real workload throughput with [`scripts/benchmark_transcode.py`](../scripts/benchmark_transcode.py). For current production deployment guides, see [`usage-docs/README.md`](../usage-docs/README.md) and [`usage-docs/06-declarative-manifests-and-streamctl.md`](../usage-docs/06-declarative-manifests-and-streamctl.md).

Your organization uses container images (`control-plane`, `playback`, `worker`, `all-in-one`) plus `streamctl`. All compute topologies, database connections, object storage backends, security policies, ABR tuning, and monitoring stacks are configured declaratively via environment variables and `streamstudio.io/v1alpha1` / `v1alpha2` manifests.

See [`MANIFEST_REFERENCE.md`](./MANIFEST_REFERENCE.md) for the complete schema and [`USAGE.md`](./USAGE.md) for client SDK integration.

---

## Topology Matrix

| Recipe | Control Plane | Workers | Dispatch Mode | Scaling Model |
|---|---|---|---|---|
| **1. EC2 / VM + Compose (`ec2-compose`)** | `--mode api` | `--mode worker` | Persistent poll (`SKIP LOCKED` + `NOTIFY`) | Fixed pool per VM (`max_concurrent_jobs`) |
| **2. EC2 + AWS ECS Fargate / Spot (`ec2-ecs`)** | `--mode api` | `--mode worker-once --claim-next` | `worker_executor: ecs_task` | Zero idle cost, 1 Fargate task per queued video |
| **3. EKS / GKE / AKS + KEDA (`eks-multi-cluster`)** | Deployment (`--mode api`, `>=2` replicas) | `Job` / `ScaledJob` (`worker-once --claim-next`) | `worker_executor: kubernetes_job` | Autoscale 0..N pods by queue depth / GPU node selector |
| **4. EC2 + Functions / Cloud Run / Lambda (`ec2-lambda-http`)** | `--mode api` | `--mode worker-http` | `worker_executor: external_webhook` | Scale-to-zero HTTP invocation (`SignedExecutionEnvelope`) |

Generate ready-to-edit YAML/Compose starters offline anytime:
```bash
streamctl blueprint ec2-compose --out docker-compose.ec2.yml
streamctl blueprint ec2-ecs --out ec2-ecs-dispatch.yaml
streamctl blueprint eks-multi-cluster --out eks-multi-cluster.yaml
streamctl blueprint ec2-lambda-http --out ec2-lambda-http.yaml
```

---

## Shared Control-Plane Hardening Baseline

Always configure these core settings across all multi-node production topologies:

```bash
export STREAM_MASTER_KEY=$(openssl rand -hex 32)
export STREAM_DATABASE__URL="postgres://stream:${DB_PASSWORD}@${PG_HOST}:5432/stream"
export STREAM_SECURITY__ADMIN_LISTEN_ADDR="0.0.0.0:9090"
export STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN="false"
export STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN="${ADMIN_TOKEN}"
export STREAM_SECURITY__HARDENED="true"
export STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL="true"
```

- **Public port `:8080`** serves upload, video metadata, and streaming (`/v1/*`, `/streams/*`, `/`) and returns **`404`** for `/admin*`, `/v1/admin*`, `/v1/storage*`, `/v1/audit*`.
- **Private port `:9090`** serves `/admin/`, `streamctl`, `/metrics`, and `/healthz/*` over private VPC / VPN / bastion only.
- Workers connect directly to Postgres and object storage using the **same `STREAM_MASTER_KEY`** and `STREAM_DATABASE__URL` (with compact PG pool `max_connections = 4` by default on worker modes).

---

## Recipe 1: EC2 + EC2 / Docker Compose (`ec2-compose`)

1. Start Postgres, Control Plane (`--mode api`), and Worker (`--mode worker`):
   ```bash
   streamctl blueprint ec2-compose --out docker-compose.yml
   docker compose up -d
   ```
2. Login and apply storage + policy:
   ```bash
   streamctl login --server http://127.0.0.1:9090 --token "$STREAM_ADMIN_BOOTSTRAP_TOKEN"
   streamctl blueprint storage-profile --provider s3 --id prod-s3 --out storage.yaml
   streamctl apply -f storage.yaml
   ```

---

## Recipe 2: EC2 Control Plane + ECS Fargate / Spot Workers (`ec2-ecs`)

1. Control Plane runs `--mode api` on EC2 (or ALB -> ECS Service) with IAM task role permission for `ecs:RunTask` and `iam:PassRole` on the worker execution role.
2. ECS Worker Task Definition uses the **`worker` image** with command:
   ```json
   ["--config", "/etc/stream/stream.toml", "--mode", "worker-once", "--claim-next"]
   ```
3. Apply `DispatchPolicy`:
   ```yaml
   api_version: streamstudio.io/v1alpha1
   kind: DispatchPolicy
   metadata:
     name: ecs-fargate
   spec:
     topology: ecs
     worker_executor: ecs_task
     accel: cpu
     max_concurrent_jobs: 10
     ecs_cluster: arn:aws:ecs:us-east-1:123456789012:cluster/media
     ecs_task_definition: stream-worker:1
     ecs_launch_type: FARGATE
     ecs_subnets: ["subnet-aaa", "subnet-bbb"]
     ecs_security_groups: ["sg-worker"]
     ecs_assign_public_ip: false
     ecs_task_cpu: "2048"
     ecs_task_memory: "4096"
   ```

---

## Recipe 3: EKS / GKE / AKS + Kubernetes Jobs / KEDA (`eks-multi-cluster`)

Works identically across AWS EKS, GCP GKE, Azure AKS, and lightweight `k3s`:

1. Create namespace & `stream-secrets` containing `master-key`, `database-url`, and `admin-bootstrap-token`.
2. Deploy Control Plane (`--mode api`, `>=2` replicas) with Service exposing HTTP `:8080` externally and `:9090` ClusterIP-only.
3. Apply `DispatchPolicy`:
   ```yaml
   api_version: streamstudio.io/v1alpha1
   kind: DispatchPolicy
   metadata:
     name: eks-jobs
   spec:
     topology: eks
     worker_executor: kubernetes_job
     accel: cpu
     max_concurrent_jobs: 16
     k8s_namespace: stream
     k8s_service_account: stream-worker
     k8s_env_from_secrets: ["stream-secrets"]
     k8s_cpu_request: "1000m"
     k8s_memory_request: "2Gi"
     k8s_ephemeral_storage_request: "10Gi"
     k8s_ttl_seconds_after_finished: 300
     worker_image: ghcr.io/ayushkumar0602/video-streaming-service-worker:latest
   ```

---

## Recipe 4: EC2 + Serverless HTTP Functions (`ec2-lambda-http`)

For AWS Lambda (Web Adapter), Google Cloud Run, or Knative stateless HTTP workers:

1. Deploy the `worker` image with:
   ```text
   CMD ["--config", "/etc/stream/stream.toml", "--mode", "worker-http"]
   ```
   The worker binds `STREAM_SERVER__HOST:STREAM_SERVER__PORT` and handles `POST /invoke` (validating HMAC / `job_token` on `SignedExecutionEnvelope`), `/healthz/live`, `/healthz/ready`, and `/metrics`.
2. Apply `DispatchPolicy` with `worker_executor: external_webhook` and `webhook_envelope_mode: signed_job_token`.

---

## Storage Backends (Vendor-Neutral)

Configure any combination simultaneously via `StorageProfile`:
- **AWS S3** (`provider: s3`, optional `public_base_url` CloudFront CDN)
- **Cloudflare R2** (`provider: r2`, `account_id`, `region: auto`)
- **MinIO / Ceph / S3-compatible** (`provider: s3`, custom `endpoint`, set `STREAM_STORAGE__ALLOW_PRIVATE_ENDPOINTS=true` only inside trusted VPC/cluster networks; IMDS `169.254.169.254` remains unconditionally blocked)
- **Google Cloud Storage** (`provider: gcs`)
- **Azure Blob Storage** (`provider: azblob`, supports Block List multipart upload)
- **Shared POSIX / Local FS** (`provider: local`, automatically uses TUS resumable chunking and hardlink staging)

---

## On-Demand Prometheus + Grafana Stack

Metrics stay disabled or unscraped until you decide to deploy the stack:

```bash
# 1. Enable worker metrics HTTP listener on worker nodes
export STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR=0.0.0.0:9091

# 2. Generate Prometheus + Grafana + 2 prebuilt dashboards (Docker Compose or K8s)
streamctl blueprint observability --target compose --out-dir ./observability
docker compose -f ./observability/docker-compose.observability.yml up -d

# Or Kubernetes (ServiceMonitor + ConfigMaps)
streamctl blueprint observability --target k8s --out ./k8s-observability.yaml
kubectl apply -f ./k8s-observability.yaml
```

Bundled dashboards:
- `grafana/dashboards/control-plane-abr-delivery.json` — API RPS, P95 latency, manifest cache & singleflight coalescing, upload resumption bytes saved.
- `grafana/dashboards/workers-uploads-deletion-cost.json` — active workers, staging disk pressure/deferrals, transcode duration, deleted bytes reclaimed, 48h upload reaper.
