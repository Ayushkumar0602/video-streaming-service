# `streamctl` CLI Guide — Usage, Compute Topologies & Operations

> **Note:** See [`usage-docs/06-declarative-manifests-and-streamctl.md`](../usage-docs/06-declarative-manifests-and-streamctl.md) for the canonical `streamctl` reference including `streamstudio.io/v1alpha2` (`TenantQuota`) and 3-plane blueprint targets (`three-plane-ecs`, `three-plane-eks`, `three-plane-compose`, `external-custom-worker`, `--playback-image`).

`streamctl` is the declarative control-plane CLI for the Video Streaming Service (analogous to `kubectl` for your streaming cluster). You use it to configure storage backends, hot-reload runtime/dispatch policies, verify direct-to-object-storage playback, monitor/retry transcode jobs, and generate zero-secret deployment blueprints.

---

## 1. Where to Use `streamctl`

`streamctl` is a **remote client binary** — you do **not** need to SSH into your server to run it. Run it from:

1. **Your developer laptop / workstation** (most common for setup, debugging, and watching jobs).
2. **CI/CD runners** (GitHub Actions, GitLab CI) using `streamctl diff` and `streamctl apply` for GitOps deployments.
3. **A bastion / jump host** when `:9090` (the admin port) is only exposed inside a private VPC.

### Network Requirement
`streamctl` talks to the Control Plane's **Admin Listener** (default port `:9090`, or `STREAM_SECURITY__ADMIN_LISTEN_ADDR`), **not** the public `:8080` API port when `public_expose_admin=false`.
- Make sure your machine's IP (or VPN/bastion) is allowed on `:9090` in your security group / firewall.
- Never expose `:9090` to `0.0.0.0/0` in production.

---

## 2. Installation & Binary Location

From the repository root:

```bash
# Option A: Build locally in the repo
cargo build --bin streamctl
./target/debug/streamctl --help

# Option B: Release build (faster startup, smaller binary)
cargo build --release --bin streamctl
./target/release/streamctl --help

# Option C: Install globally into ~/.cargo/bin so `streamctl` works from any folder
cargo install --path crates/streamctl
streamctl --help
```

---

## 3. Authentication & Contexts

### Login & Save a Context
```bash
streamctl login \
  --server http://<CONTROL_PLANE_IP>:9090 \
  --token "<ADMIN_BOOTSTRAP_TOKEN>" \
  --context prod-us-east
```
This saves the server URL and token locally in your `streamctl` config (`~/.config/streamctl/config.toml` or `$STREAMCTL_CONFIG`).

### Switch or Inspect Contexts
```bash
streamctl context list
streamctl context use prod-us-east
```

### One-Off Overrides (CI / Ephemeral Scripts)
You can bypass saved contexts using flags or environment variables:
- `--config <PATH>` or `STREAMCTL_CONFIG`
- `-c, --context <NAME>` or `STREAMCTL_CONTEXT`
- `--server <URL>` and `--token <TOKEN>` (never persisted unless running `login`)
- `-o, --output <table|wide|json|yaml>` for machine-readable output

---

## 4. Declarative Manifests (`diff`, `apply`, `rollback`)

`streamctl` reconciles YAML manifests with `${ENV_VAR}` interpolation so secrets are never hardcoded in Git.

```bash
# 1. Preview changes without mutating the cluster
streamctl diff -f manifests/ -R

# 2. Apply a file or directory recursively
streamctl apply -f manifests/ -R

# 3. Inspect active manifest & revision history
streamctl get manifest -o yaml
streamctl get revisions

# 4. Roll back to a previous immutable revision if needed
streamctl rollback <REVISION_ID>
```

---

## 5. How Configuration Depends on Your Compute Topology

Your **Control Plane** (`--mode api` or `--mode all`) and **Workers** (`--mode worker` or `--mode worker-once`) can run across different compute setups. Configure `DispatchPolicy` (`kind: DispatchPolicy`) to match how workers are launched:

| Compute Setup | Control Plane | Worker Execution (`worker_executor`) | `worker_mode` | Best For |
|---|---|---|---|---|
| **Local Dev / Single Box** | `--mode all` (SQLite/Postgres) | Embedded / in-process (`api/embedded`) | N/A | Local testing, 1-command startup |
| **Single VM / EC2 + Docker** | `--mode api` + Postgres | Persistent worker container (`--mode worker`) | `worker` | Low-traffic / fixed-cost VM |
| **AWS EC2 + ECS Fargate** | `--mode api` on EC2 | On-demand Fargate task (`ecs/ecs_task`) via webhook/bridge | `worker-once` | Zero idle worker cost, parallel scale-out per video |
| **Kubernetes + KEDA** | Deployment (`--mode api`) | `ScaledJob` (`k8s_job`) triggered on queue depth | `worker-once` | K8s clusters with GPU or CPU node pools |

### Example: ECS Fargate (`ecs_task`)
When running Control Plane on EC2 and workers on **ECS Fargate**:
- Control Plane runs `--mode api` and dispatches via `webhook_url: "http://127.0.0.1:9191"` (the IAM-backed RunTask bridge).
- Each uploaded video spawns an ephemeral Fargate container running `--mode worker-once --claim-next` that transcodes, uploads HLS/CMAF + thumbnails to S3/R2, and exits `0`.
- `max_concurrent_jobs` in `DispatchPolicy` controls how many Fargate tasks can run in parallel.
- Worker CPU/Memory (e.g., `2048` CPU / `4096` MB RAM for 1080p multi-rendition jobs) is set in your ECS Task Definition.

### Generate Compute Blueprints (`streamctl blueprint`)
`streamctl` can generate **zero-secret** deployment templates directly from your live cluster state:

```bash
# Render an ECS Fargate task/service blueprint
streamctl blueprint ecs-fargate --db postgres --topology split --worker-mode worker-once --out ecs.yaml

# Render Kubernetes KEDA ScaledJob manifests
streamctl blueprint k8s-scaledjob --db postgres --topology split --worker-mode worker-once --out k8s.yaml

# Render Docker Compose for single-host or split local testing
streamctl blueprint docker-compose --db postgres --topology split --out docker-compose.yml

# Render systemd unit files for bare-metal / VM Linux hosts
streamctl blueprint systemd --db postgres --topology split --out systemd.txt

# Render .env skeleton (keys only, no secrets)
streamctl blueprint env --db postgres --out .env.example

# Offline multi-infra & storage scaffolds (no live control-plane needed)
streamctl blueprint storage-profile --provider s3 --id prod-s3 --out storage.yaml
streamctl blueprint ec2-ecs --out ec2-ecs.yaml
streamctl blueprint eks-multi-cluster --out eks-multi-cluster.yaml
streamctl blueprint ec2-lambda-http --out ec2-lambda-http.yaml
streamctl blueprint ec2-compose --out docker-compose.ec2.yml

# On-demand Prometheus + Grafana + 2 prebuilt Grafana JSON dashboards
streamctl blueprint observability --target compose --out-dir ./observability
streamctl blueprint observability --target k8s --out ./k8s-observability.yaml
```

---

## 6. Storage Profiles & Playback Verification (`streamctl storage`)

Every video can target a named `StorageProfile` (AWS S3, Cloudflare R2, MinIO, GCS, Azure Blob, or `local`).

```bash
# List configured storage profiles & active default
streamctl storage list
streamctl storage status

# Test Put / Get / Delete connectivity from the Control Plane
streamctl storage test <PROFILE_ID>

# Test direct browser playback (CORS OPTIONS preflight + Range GET bytes=0-15)
streamctl storage verify-playback <PROFILE_ID> --origin https://your-player-domain.com

# Switch the global default upload/storage target
streamctl storage set-default <PROFILE_ID>
```

> **Important for S3 / Cloudflare R2:**  
> When `STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL=true` is enabled, the Control Plane responds with `307 Temporary Redirect` to a presigned object URL. Your S3 or R2 bucket **must** have a CORS policy allowing `GET`, `HEAD`, `PUT`, `POST`, header `Range`, and exposing `ETag`, `Content-Range`, `Accept-Ranges`, `Content-Length`. Always run `streamctl storage verify-playback <PROFILE_ID> --origin <YOUR_ORIGIN>` to verify before testing in the browser.

---

## 7. Monitoring Jobs, Cluster Health & Audit Logs

```bash
# Cluster overview (mode, DB, active storage, queue depths, staging pressure)
streamctl get overview

# Active hot-reloadable runtime policy
streamctl get runtime-policy

# List transcode jobs
streamctl jobs list

# Live-watch all jobs or a single job ID (Ctrl-C to exit)
streamctl jobs watch
streamctl jobs watch <JOB_ID>

# Retry a failed/cancelled job or cancel a queued/running one
streamctl jobs retry <JOB_ID>
streamctl jobs cancel <JOB_ID>

# Inspect immutable security/control-plane audit events
streamctl audit
```

---

## 8. Access Control & RBAC (`streamctl auth`)

Manage authentication modes (`disabled`, `api_key`, `jwt`, `oidc`), playback signing security, and dynamic RBAC API keys directly from `streamctl` (hot-reloaded without restarting the server):

```bash
# Inspect your signed-in identity, roles, and effective permissions
streamctl auth whoami

# Show active auth & playback security policy
streamctl auth status

# Switch auth mode to RBAC API keys and enable signed playback tokens for private streams
streamctl auth set-policy \
  --mode api_key \
  --allow-public-streams false \
  --playback-token-ttl-secs 900 \
  --playback-signing-secret "<32+_BYTE_SECRET>"

# Create scoped RBAC API keys (roles: admin, operator, writer, read_only)
streamctl auth keys create --name ci-uploader --role writer --tenant acme --ttl-days 90 -o json
# Note: `-o json` returns both `"key"` and `"secret"` (and revoking immediately evicts active caches cluster-wide).
streamctl auth keys create --name oncall-ops --role operator

# List active/revoked dynamic API keys (never reveals secrets or hashes)
streamctl auth keys list

# Revoke a compromised or unused API key immediately
streamctl auth keys revoke <KEY_ID>
```

