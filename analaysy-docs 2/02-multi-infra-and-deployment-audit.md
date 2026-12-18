# 02 — Multi-Infrastructure Working Claims & Deployment Assets Audit

Audited against `Dockerfile`, `docker-compose.yml`, `docker-compose.production.yml`, `buildspec.yml`, `crates/streamctl/src/blueprints.rs`, `crates/stream-api/src/routes/mod.rs`, `crates/stream-worker/src/adapters/*`, `crates/stream-worker/src/dispatch/*`, and `usage-docs/08–12` at commit `fbd28b7`.

## 1. Multi-Infrastructure Topology Validation Matrix

| Claimed Topology | Verdict | What Works Today | Verified Production Blockers |
| --- | --- | --- | --- |
| **`ec2 + ec2` (Single & Autoscaling)** | **Partially Broken** (shipped manifests) / **Works** (custom wiring) | Three-plane binaries (`stream-control-plane`, `stream-playback`, `stream-worker`) support DB-less HTTP polling over HTTPS with horizontal worker scaling. | 1) `docker-compose.production.yml:186` points `worker` at `http://control-plane:8080`, which returns `404` under hardened dual-listener mode (`routes/mod.rs:129-131, 216-219`). 2) `streamctl` `ec2-compose` blueprint (`blueprints.rs:685-729`) omits `playback` entirely and couples `worker` to `STREAM_DATABASE__URL` + `STREAM_MASTER_KEY`. |
| **`ec2 + ecs` (Fargate / Fargate Spot)** | **Partially Broken** | `adapters/ecs.rs` implements native SigV4 `RunTask`, `FARGATE`/`FARGATE_SPOT` `capacityProviderStrategy` (`ecs.rs:241-246`), subnet validation (`ecs.rs:155-166`), and per-job `--mode worker-once --job-id` overrides (`ecs.rs:189`). | 1) Push-only dispatches stall permanently in `pending` when the 32-permit semaphore saturates (`dispatch/mod.rs:28, 344-354`) or ECS throttles (`maintenance.rs:87-149` only sweeps expired *leased* jobs). 2) Spot fallback (`ecs.rs:484-523`) ignores HTTP 400/500 (`ThrottlingException`) and swallows fallback errors. 3) `streamctl` `ec2-ecs` blueprint (`blueprints.rs:396-408`) sets `HARDENED=true` without required CORS/rate-limit/auth/worker-token env vars and crashes on boot. |
| **`eks + eks` (K8s Jobs / GPU / Spot / KEDA / Karpenter)** | **Fragile / Partially False** | `adapters/kubernetes.rs:531-638` creates hardened `batch/v1` Jobs (`readOnlyRootFilesystem`, `runAsNonRoot`, UID `10001`, `drop: ALL`, `seccompProfile: RuntimeDefault`, `emptyDir`, `ttlSecondsAfterFinished`). | 1) **No GPU or Spot scheduling in `KubernetesJobTemplate` (`kubernetes.rs:233-252, 543-638`)**: zero support for `nvidia.com/gpu`, `tolerations`, `affinity`, `priorityClassName`, or `runtimeClassName`. 2) `activeDeadlineSeconds` defaults to `3600s` (`kubernetes.rs:644`), half of `DEFAULT_TRANSCODE_TIMEOUT = 7200s`, killing valid long transcodes. 3) `usage-docs/12:161, 180-182, 265, 285` points workers at `:8080` (`404`). 4) `streamctl` `eks-multi-cluster` blueprint (`blueprints.rs:428-435, 511, 562-571`) fails hardened boot, omits `playback`, omits `readOnlyRootFilesystem` on control-plane, and omits `k8s_env_from_secrets` on Jobs. 5) Hits push-only `pending` job stall. |
| **`ec2 + lambda` (Serverless / `worker-http` / `external_webhook`)** | **Not Viable for Production Transcode** | HMAC-signed `ExternalWebhookExecutor` (`adapters/http_webhook.rs`) and `stream-server --mode worker-http` (`internal_workers.rs:3080-3261`) authenticate `POST /invoke`. | 1) `handle_worker_invoke` (`internal_workers.rs:3240`) runs `execute_job_id` **synchronously inline** before returning `200 OK`. 2) `ExternalWebhookExecutor` holds the HTTP connection open (120s default / 900s max, `http_webhook.rs:16-25`) and pins one of the 32 global dispatch permits (`dispatch/mod.rs:28, 344-354`). 3) No AWS Lambda `Invoke` (`InvocationType: Event`) or SigV4 for `AWS_IAM` Function URLs; incompatible with API Gateway's 29s timeout and Lambda's 15m / `/tmp` limits. 4) `worker-http` readiness hardcodes `"ready"` with a throwaway `AtomicBool` (`stream-server/src/lib.rs:1350-1366`), breaking graceful drain. 5) `ec2-lambda-http` blueprint (`blueprints.rs:640-644`) couples `worker-http` to DB + `STREAM_MASTER_KEY`. |
| **Bare Metal / Hybrid On-Prem / GCP / Azure / R2** | **Pull CPU Works / GPU Image False** | DB-less `stream-worker --mode worker` works over outbound HTTPS with zero DB/KMS credentials. Multi-cloud BYOS (`s3`, `r2`, `gcs`, `azblob`, `minio`, `local`) is compiled into default release binaries (`stream-storage/Cargo.toml:8`). | 1) Official GHCR `worker` image (`Dockerfile:70-83`) has **no** NVIDIA CUDA/NVENC, Intel QSV, or VAAPI drivers—GPU nodes require a custom image. 2) Hardened mode (`config.rs:1945-1968`) forbids `allow_private_endpoints = true`, blocking private RFC1918 MinIO/Vault/Redis/webhook hosts on-prem unless hardened mode is disabled. 3) `kubernetes.rs:759` hardcodes `executor_name()` to `"eks"` even on GKE/AKS/k3s. |

## 2. Container & Docker Compose Audit

### `Dockerfile` & `buildspec.yml`
- **Strengths:** Multi-stage build with pinned SHA256 base digests, non-root `USER 10001:10001` across all 4 targets (`control-plane`, `playback`, `worker`, `all-in-one`), `--healthcheck` on HTTP planes, and `HEALTHCHECK NONE` on `worker` (`Dockerfile:28-32, 44, 60, 90, 107`).
- **P0 — No GPU Userspace Drivers (`Dockerfile:70-83`, `buildspec.yml:14, 65-71`):** `worker-base` installs only Debian `ffmpeg` + musl Shaka `packager` v3.9.3. No CUDA/NVENC, Intel QSV, or Mesa VAAPI libraries are present, contradicting `README.md:83` and `usage-docs/10:175-177, 288-297`.
- **P1 — Broken `--healthcheck` in Hardened Mode (`Dockerfile:49, 65, 112`, `stream-server/src/lib.rs:668-700`, `health.rs:89-97`):** Container `HEALTHCHECK` runs `stream-control-plane --healthcheck`, which probes `GET /healthz` unauthenticated. In hardened mode, `/healthz` requires authentication (`401`), causing container orchestrators (Docker/ECS/K8s) to mark healthy hardened control-plane pods as **unhealthy** and restart-loop them!
- **P2 — Fail-Open Example Config Baked into Writable `/etc/stream` (`Dockerfile:32, 40, 57, 87, 101`):** Copies `stream.example.toml` into `/etc/stream/stream.toml` owned by `stream:stream`. Should be `root:root` `0644` (read-only to UID `10001`) or omitted in production images so misconfigured deployments fail fast instead of falling back to permissive example settings.

### `docker-compose.yml` & `docker-compose.production.yml`
- **P0 — Hardened Worker Port 404 (`docker-compose.production.yml:89-91, 186`):** `control-plane` runs with `STREAM_SECURITY__HARDENED: "true"`, `STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN: "false"`, and `STREAM_SECURITY__ADMIN_LISTEN_ADDR: 0.0.0.0:9090`. `worker` sets `STREAM_CONTROL_PLANE_URL: http://control-plane:8080`, causing every worker claim/heartbeat/upload call to receive `404 Not Found`.
- **P0 — `all-in-one` `tmpfs` OOM Trap (`docker-compose.yml:15, 19`):** Sets `mem_limit: 2g` alongside a RAM-backed `tmpfs` of `size=2g` on `/data/tmp`. Because `tmpfs` counts against the cgroup memory limit, staging any video >~1.4 GiB (plus Rust + FFmpeg RSS) OOM-kills the container. (Note: `docker-compose.production.yml:183-184` properly uses a disk-backed volume `worker_tmp:/data/tmp`.)
- **P2 — Empty Secret Env Passthrough (`docker-compose.production.yml:86, 88, 145, 147`):** Passes `STREAM_MASTER_KEY: ${STREAM_MASTER_KEY:-}` and `VAULT_TOKEN: ${VAULT_TOKEN:-}` as empty strings when unset.

## 3. Concrete Remediation Plan

### P0 Fixes
1. **Fix hardened worker control routing (`:8080` → `:9090`)**:
   - Update `docker-compose.production.yml:186` to `STREAM_CONTROL_PLANE_URL: http://control-plane:9090`.
   - Update `usage-docs/12` K8s manifests to expose `containerPort: 9090` on an internal-only `ClusterIP` Service and point `stream-worker` at `:9090`.
2. **Fix `--healthcheck` target (`stream-server/src/lib.rs:668-700`)**:
   - Probe `/healthz/live` (liveness) or `/healthz/ready` (readiness) instead of `/healthz` so hardened containers pass `HEALTHCHECK`.
3. **Add `pending_job_dispatch_sweep` for push-only topologies (`dispatch/mod.rs:344-399`, `maintenance.rs:87-149`)**:
   - Periodically query `pending` jobs older than `dispatch_retry_after_secs` (bounded by a rate limit and `FOR UPDATE SKIP LOCKED`) and re-invoke `ComputeExecutor::dispatch` with exponential backoff.
4. **Fix `streamctl` blueprints (`blueprints.rs:396-408, 428-435, 511, 562-571, 640-644, 685-729`)**:
   - Add required hardened env vars (`STREAM_SERVER__CORS_ALLOWED_ORIGINS`, `STREAM_SERVER__RATE_LIMIT_RPS`, `STREAM_AUTH__MODE`, `STREAM_WORKER_CONTROL_TOKEN`) to `ec2-ecs` and `eks-multi-cluster`.
   - Include `playback` service/deployment in `ec2-compose` and `eks-multi-cluster`, add `k8s_env_from_secrets` + `k8s_service_account` to EKS dispatch manifests, and decouple `worker` / `worker-http` from `STREAM_DATABASE__URL` + `STREAM_MASTER_KEY`.
5. **Fix `docker-compose.yml:15, 19` OOM trap**: Replace `tmpfs` `/data/tmp` with a named volume (or cap `tmpfs` to `<= 25%` of `mem_limit`).
6. **GPU container parity**: Add a `worker-gpu` Dockerfile target (CUDA/NVENC + VAAPI/QSV) and CI build in `buildspec.yml`, or explicitly state in `README.md:83` and `usage-docs/10` that the default GHCR image is CPU-only.

### P1 Fixes
1. **Extend `KubernetesJobTemplate` (`adapters/kubernetes.rs:233-252, 543-644`)**:
   - Add `gpu_resource_key` / `gpu_limit` (e.g., `nvidia.com/gpu: "1"`), `tolerations`, `node_affinity`, `priority_class_name`, and `runtime_class_name`.
   - Derive `activeDeadlineSeconds` from `transcode_timeout_secs + 600` instead of hardcoding `3600s`.
   - Return `"kubernetes"` (not hardcoded `"eks"`) from `executor_name()`.
2. **Make `worker-http` / Lambda viable (`internal_workers.rs:3240`, `adapters/http_webhook.rs`, `stream-server/src/lib.rs:1350-1366`)**:
   - Return `202 Accepted` immediately after validating the HMAC/job token and spawning background execution (with bounded concurrency and proper `shutting_down` readiness wiring), and add a native async AWS Lambda adapter (`lambda:InvokeFunction` with `InvocationType: Event` + SigV4) or SQS trigger option.
3. **Harden ECS Spot fallback (`adapters/ecs.rs:484-523`)**:
   - Retry HTTP 400/500 `ThrottlingException` with jittered backoff, trigger on-demand fallback on capacity/throttle errors, and surface fallback failure diagnostics instead of swallowing them.
