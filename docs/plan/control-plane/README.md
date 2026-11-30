# Pure-Software Control Plane, `streamctl` CLI & Split Container Architecture

> **Goal:** Deliver a zero-hardcoding, infrastructure-agnostic video streaming & transcoding product packaged cleanly into **two runtime images** (`control-plane` and `worker`, plus an optional `all-in-one` convenience target), managed declaratively or interactively through a **dedicated `/admin` console** (completely separated from the testing player dashboard) and an ArgoCD-style **`streamctl` developer CLI**.

---

## 1. Product Boundary: What We Own vs. What the Developer Owns

Developers run this software on whatever compute platform they choose (EC2, Docker Compose, EKS/Kubernetes, ECS/Fargate, Cloud Run, Nomad, bare metal). Scaling rules, VM sizing, CPU/RAM reservations, and auto-scaling triggers belong to the developer — **we do not hardcode infrastructure or compute scaling logic inside core code**. Instead, we provide clean, well-behaved binaries/images, strict contracts, live monitoring, and ready-to-use setup blueprints.

```
+-----------------------------------------------------------------------------+
|                    DEVELOPER INFRASTRUCTURE (User-Owned)                    |
|  - Database (SQLite / Postgres)     - KMS / STREAM_MASTER_KEY / OIDC IDP   |
|  - Object Store (R2/S3/Azure/GCS)   - Scaling (KEDA/HPA/ECS/ASG/Systemd)   |
+--------------------------------------^--------------------------------------+
                                       |  Env + Manifests (Zero Hardcoding)
+--------------------------------------v--------------------------------------+
|                      OUR PRODUCT BOX (Two Clean Images)                     |
|                                                                             |
|  [1] CONTROL-PLANE IMAGE (--mode api)                                       |
|      - Public Data/API: /v1/videos, /v1/uploads, /streams/*, /watch/*       |
|      - Dedicated /admin Console (Auth-gated; separate from testing player)  |
|      - ArgoCD-style API: /v1/admin/* (Multi-Manifest, Diff, Rollback,       |
|        Monitoring Overview, CORS/Playback Probe, Setup Blueprint Generator) |
|      - NO FFmpeg / Shaka Packager bloat (~40 MB runtime)                   |
|                                                                             |
|  [2] WORKER IMAGE (--mode worker  OR  --mode worker-once [--claim-next])    |
|      - FFmpeg + ffprobe + Shaka Packager + worker binary                    |
|      - Spins up on demand (--claim-next or --job-id), pulls encrypted       |
|        storage & media config, transcodes, pushes CMAF/HLS/DASH, exits 0    |
|      - NO static web UI assets                                              |
|                                                                             |
|  [3] DEVELOPER CLI (streamctl)                                              |
|      - Context auth, apply -f <file|dir> -R, diff, get, rollback,           |
|        storage probe, jobs watch/retry, blueprint export                    |
+-----------------------------------------------------------------------------+
```

---

## 2. Deep Codebase Audit: Current Flaws & Edge Cases Solved by This Plan

Inspecting the baseline repo (`v0.5-control-plane-baseline` @ `ccaf516`) surfaced 10 concrete production gaps:

1. **Admin UI Coupled Inside Testing Player (`web/index.html`):** Tab 4 (`#tab-panel-manifest`) and `#r2-config-card` sit inside the public/testing ABR lab (`/`). There is no `/admin` boundary, no admin login gate, and no form UI for S3, Azure Blob, GCS, or runtime policies.
2. **Missing Developer CLI:** Only `stream-server` exists; developers have no terminal CLI (`streamctl`) supporting single manifests, multi-document `---` YAML, directories, live diffs, or context switching.
3. **Monolithic Container Image (`Dockerfile`):** Ships FFmpeg, Shaka Packager, and static UI together regardless of node role, inflating API image size and attack surface.
4. **On-Demand Worker Requires Exact `--job-id` (`stream-server/src/main.rs:70`, `lib.rs:416`):** External autoscalers (KEDA ScaledJob, Cloud Run Job, AWS Batch) spin up a container when queue depth > 0 without knowing a specific `job_id`. Workers need `--mode worker-once --claim-next` to claim 1 available job atomically and exit cleanly (`0`).
5. **Manifest Updates Skip Non-Secret Edits (`manifest.rs:430-455`):** `reconcile_manifest_profiles` silently `continue`s if `secret_access_key` is omitted — so editing `delete_raw_after_ready`, `is_default_upload`, `enabled`, or `public_base_url` with `secret://profile/<id>` does nothing!
6. **Manifest Rollback Leaves Live State Stale (`manifest.rs:275-280`):** `rollback_manifest` flips the revision row in SQL without re-syncing `storage_profiles`, `StorageResolver`, runtime dispatch/media/auth policies, or broadcasting `ClusterEvent::StorageProfileChanged`.
7. **Compute Executors Are Unwired (`compute.rs` vs `uploads.rs:1370`):** `KubernetesJobExecutor`, `EcsTaskExecutor`, and `ExternalWebhookExecutor` exist in `crates/stream-worker/src/compute.rs` but upload completion only calls `state.queue.enqueue(...)` — push-trigger dispatch is never invoked.
8. **Silent `307` Browser Playback CORS Trap:** When `redirect_segments_to_public_url = true`, browsers follow `307` redirects directly to R2/S3/Azure/GCS. Without bucket CORS (`Access-Control-Allow-Origin` + `Access-Control-Expose-Headers: Content-Range, Accept-Ranges, ETag`), playback fails with `fragLoadError`. Neither `/admin` nor CLI probes actual CORS/Range playback today.
9. **AES-128 Key Split-Brain Risk (`stream-server/src/lib.rs:295`):** `resolve_aes128_derivation_secret` falls back from `STREAM_MASTER_KEY` to `jwt_hs256_secret` to `admin_bootstrap_token`. If an ephemeral worker and API share different fallback tokens without sharing `STREAM_MASTER_KEY`, encrypted HLS playback breaks silently.
10. **Minimal Operational Monitoring:** `/healthz` and Prometheus `/metrics` lack a unified control-plane JSON summary of queue depth, oldest pending age, leased/running workers, dead/failed jobs, staging pressure, expired uploads, and cost-waste warnings (e.g., profiles with `delete_raw_after_ready = false`).

---

## 3. Non-Negotiable Architecture Constraints

* **SOLID + Hexagonal Purity:** `crates/stream-core` holds **zero** cloud SDKs, SQL drivers, or HTTP clients (`Cargo.toml` verified). All control-plane mutations flow through segregated traits (`MetadataStore`, `JobQueue`, `StorageResolver`, `StorageProfileRegistry`, `ClusterControlBus`, `ComputeExecutor`).
* **Zero Hardcoding:** No hardcoded endpoints, buckets, regions, domains, credentials, or fixed scaling assumptions inside Rust or frontend source. Everything comes from env/TOML, encrypted SQL profiles, or declarative manifests (`${ENV_VAR}` supported in CLI).
* **Fail-Closed Security:** Every `/v1/admin/*`, `/v1/storage/*`, `/v1/diagnostics/*`, and `/v1/audit/*` endpoint requires validated admin auth on non-loopback binds (or explicit `[auth]`). Optional dedicated `[security].admin_listen_addr` isolates admin APIs + `/admin` UI onto a private/VPN interface.
* **Cost Efficiency First:** Zero-proxy data plane (`Presigned PUT` + `307` redirects + CORS probe), automatic `delete_raw_after_ready` cost alerts, H.264/AAC `-c copy` remux fast-path, and stateless `--mode worker-once --claim-next` containers scaling to zero when idle.

---

## 4. Four-Phase Roadmap & Detailed Documents

| Phase | Document | Scope & Deliverables |
| :--- | :--- | :--- |
| **Phase 1** | [phase-1-core-box-contract-split-images-and-runtime-policy.md](./phase-1-core-box-contract-split-images-and-runtime-policy.md) | Fix manifest bugs (`secret://` non-secret reconciliation, rollback re-sync), modular resource Kinds + multi-doc `---` YAML bundle parsing, runtime policy hot-reload table + control-bus broadcast, `--mode worker-once --claim-next` on-demand worker contract, strict AES-128 key parity guard, and multi-target `Dockerfile` (`control-plane`, `worker`, `all-in-one`). |
| **Phase 2** | [phase-2-control-plane-observability-and-blueprint-api.md](./phase-2-control-plane-observability-and-blueprint-api.md) | Control-plane monitoring API (`GET /v1/admin/overview` queue/lease/cost/health metrics, job retry/cancel/list), live Bucket CORS + Range playback verification probe (`POST /v1/storage/profiles/{id}/verify-playback`), outbox-safe `ComputeExecutor` dispatch bridge (`uploads.rs` -> dispatcher), optional isolated `admin_listen_addr`, and `GET /v1/admin/blueprints/{target}` setup generator. |
| **Phase 3** | [phase-3-streamctl-cli-argocd-workflow.md](./phase-3-streamctl-cli-argocd-workflow.md) | New workspace crate `crates/streamctl`: multi-context login (`~/.config/streamctl/config.toml`), `apply -f <file\|dir> -R` (single, multi-doc, directory, `--prune`, `${ENV_VAR}` resolution), `diff`, `get`, `rollback`, `storage test/verify-playback`, `jobs watch/retry/cancel`, `audit`, and `blueprint export`. |
| **Phase 4** | [phase-4-dedicated-admin-portal-and-clean-separation.md](./phase-4-dedicated-admin-portal-and-clean-separation.md) | Strip admin controls out of testing dashboard (`web/index.html`) so `/` is a clean Stream Player & ABR Lab, and build dedicated `/admin` portal (`web/admin/`): auth login gate, live monitoring & cost dashboard, multi-cloud storage CRUD + CORS fixer, interactive Configurator + YAML Diff/Rollback, Audit explorer, and Setup Assistant wizard. |

---

## 5. Master Pre-Release Quality Gate (Applies to Every Phase)

Every phase concludes with explicit tests, security audit, and verification before tagging:
1. `cargo fmt --all -- --check`
2. `cargo clippy --workspace --all-targets -- -D warnings`
3. Feature-matrix compilation checks (`--no-default-features` + `--all-features`)
4. `cargo test --workspace --all-features` (unit, negative security, race/concurrency, contract tests)
5. Frontend syntax & route checks (`node --check`, no `/admin` leaks into `/`)
6. Docker multi-target build verification (`--target control-plane` and `--target worker`) + clean live EC2/cloud smoke test.
