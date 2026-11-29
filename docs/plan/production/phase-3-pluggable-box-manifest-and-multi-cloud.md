# Phase 3 — "Core Box + Attachment Manifest" Engine & Multi-Cloud Compute/Storage

**Priority:** Platform Deliverable (Enables external developers to plug in AWS, Azure, Cloudflare, GCP, EKS, ECS, or custom services declaratively via Manifest YAML/JSON or Admin UI)  
**Crates Touched:** `stream-core`, `stream-storage`, `stream-queue`, `stream-media`, `stream-api`, `stream-worker`, `stream-server`, `web`

---

## 1. Implementation Plan (LLD & SOLID Design)

### 1.1 Declarative Deployment & Attachment Manifest (`stream-core/src/manifest.rs`)
* **Problem:** Configuration is frozen at boot (`figment` TOML/env). Developers cannot attach/swap compute topologies, cloud providers, queues, or CDN signers through a single versioned contract or UI.
* **Design (Strict Hexagonal Core Box + Attachment Registry):**
  * Define versioned schema `PlatformManifestV1` (`apiVersion: streamstudio.io/v1alpha1`, `kind: DeploymentManifest`):
    - `spec.compute`: `{ topology: embedded | ecs | eks | remote_worker, worker_executor, accel, max_concurrent_jobs, min_free_staging_gb, autoscaling_hints }`
    - `spec.metadata_store`: `{ provider: sqlite | postgres, max_connections, read_replica_url_secret }`
    - `spec.job_queue`: `{ provider: sql_poll | sqs | redis_streams | nats, endpoint, queue_name, visibility_secs, dlq_name }`
    - `spec.secrets_kms`: `{ provider: local_aead | aws_kms | azure_key_vault | gcp_kms | vault, key_ref }`
    - `spec.storage_profiles[]`: multi-provider attachment specs (`local`, `s3`, `r2`, `azure_blob`, `gcs`) with per-profile `upload_mode`, `delete_raw_after_ready`, `edge_delivery` binding
    - `spec.auth_idp`: `{ mode: disabled | api_key | jwt | oidc, issuer, jwks_uri, audience, tenant_claim }`
    - `spec.media_defaults`: `{ profiles, custom_profiles, remux_if_compatible, encryption_mode }`
  * Store applied manifests as immutable revisions in `deployment_manifests (version, checksum_sha256, manifest_yaml, applied_by, applied_at, status)` with **dry-run preflight validation + 1-click rollback (`POST /v1/admin/manifest/rollback/{version}`)**!
  * Secret references (`secret://...` or write-only secret inputs) are resolved/sealed strictly via `SecretCipher` before saving—exported manifests always emit redacted `secret://profile/<id>` placeholders (`GET /v1/admin/manifest` never exports raw keys!).

### 1.2 Multi-Cloud Storage Adapters (`stream-storage` via `OpenDAL`)
* **Design (OCP — Provider Factory Registry):**
  * Replace hardcoded `match backend { Local | S3 }` with a `StorageProviderFactory` registry keyed by provider slug (`"local"`, `"s3"`, `"r2"`, `"azblob"`, `"gcs"`):
    * **`"azblob"` (Azure Blob Storage):** Uses `opendal::services::Azblob` (container, account_name, account_key / SAS / MSI endpoint) + native **Azure SAS presigned PUT/GET** signer implementing `presign_put` & `EdgeUrlSigner`!
    * **`"gcs"` (Google Cloud Storage):** Uses `opendal::services::Gcs` (bucket, service-account JSON key encrypted via `SecretCipher` or Workload Identity) + **GCS V4 Signed URLs**!
    * **`"s3"` / `"r2"`:** Uniform 8 MiB multipart rules applied for R2 (`S3_MULTIPART_CHUNK_SIZE`) and generic S3 (`AWS`, `MinIO`, `Wasabi`, `DigitalOcean Spaces`, `Backblaze B2`).

### 1.3 Pluggable Compute & Transcode Execution (`ComputeExecutor` Port)
* **Problem:** Developers running on **EKS** or **ECS** want `stream-api` lightweight pods to dispatch transcode work either to embedded workers, **ECS Fargate/GPU tasks**, **Kubernetes `batch/v1 Job` pods** (isolated CPU/RAM/GPU per video + Spot tolerations!), or external managed media APIs.
* **Design (DIP + Strategy):**
  * Define `TranscodeDispatcher` / `ComputeExecutor` trait in `stream-core`:
    * `EmbeddedWorkerExecutor` (existing `PipelineOrchestrator` running in `worker`/`all` mode).
    * `KubernetesJobExecutor` (submits `batch/v1 Job` on EKS/K8s pointing to `stream-server --mode worker-once --job-id <id>` image with configurable nodeSelector/GPU tolerations, watches completion/heartbeat cleanly!).
    * `EcsTaskExecutor` (launches ECS Fargate / EC2 GPU task via AWS `RunTask` passing `--job-id <id>`, with SQS/DB lease safety).
    * `ExternalWebhookExecutor` (dispatches signed job payload to external GPU fleet or managed media pipeline + receives signed completion callback).
  * **Why `--mode worker-once --job-id <id>` preserves Core Box decoupling:** Even on EKS Jobs or ECS RunTask, the worker container runs the exact same `PipelineOrchestrator::execute_single_job(job_id)` from the Core Box—zero duplicate pipeline code!

### 1.4 External Message Brokers & OIDC Identity (`stream-queue` & `stream-api`)
* **Pluggable `JobQueue` implementations behind Cargo feature flags (`sqs`, `nats`, `redis-queue`):**
  * Keep SQL `jobs` table as durable source-of-truth/state machine (`videos` status + attempts + audit), and use SQS/NATS/Redis Streams as the fast **push dispatch channel** (eliminating 500 ms DB polling across 100 workers + enabling **AWS/KEDA queue-depth auto-scaling** natively!).
* **OIDC / JWKS Auth Attachment (`stream-api/src/auth.rs`):**
  * Add dynamic JWKS caching + key-rotation (`kid` lookup + `5 min` background refresh) alongside `ApiKey` and `JwtHs256`, allowing external developers to connect **Cognito, Auth0, Keycloak, Okta, or Clerk** cleanly from the Manifest or Admin UI.

### 1.5 Compatibility Remux Fast-Path & Media Encryption (`stream-media` + `stream-worker`)
* **Remux Fast-Path (`media_defaults.remux_if_compatible`):** If source is already H.264/AAC MP4 with compliant keyframe GOP alignment and the user selects `"source"` / passthrough profile, skip `libx264` re-encode and repackage directly with Shaka/FFmpeg (`~20x` faster, near-zero CPU!).
* **Media Encryption Plugin (`EncryptionKeyProvider`):** Wire existing `EncryptionSpec` in `TranscodeRequest` & `PackageRequest` to a pluggable `EncryptionKeyProvider` (AES-128 HLS key URI or CENC ClearKey/Widevine SPEKE-compatible CPIX endpoint) so `orchestrator.rs` no longer hardcodes `encryption: None`.

### 1.6 Control-Plane Admin UI (`web/`)
* Add **"Platform Attachments & Manifest"** studio tab (or drawer in Admin view):
  * Visual attachment cards for **Compute Mode (`EC2 / ECS / EKS / Remote`)**, **Storage Profiles (`Local / R2 / S3 / Azure Blob / GCS`)**, **Edge/CDN Signing**, **Queue/DB Status**, and **Auth/OIDC**.
  * **YAML/JSON Manifest Editor** with live **"Validate & Dry-Run Probes"**, **"Apply Revision"**, **"Export Redacted Manifest"**, and **"Rollback to Previous Revision"**.

---

## 2. Testing Plan (Phase 3)

| Layer | Test Cases & Verification Method |
| :--- | :--- |
| **Manifest Validation & Rollback** | 1. Reject invalid manifest schemas, circular/missing secret refs, conflicting default storage targets, or unreachable/SSRF endpoints during `Dry-Run` **without mutating active runtime config**.<br>2. Apply v1 -> apply v2 -> rollback to v1 -> verify checksums, DB state, and zero secret exposure in exported YAML. |
| **Multi-Cloud Storage Contract Suite** | 3. Run the **same parameterized LSP contract suite** (`put_stream`, `put_bytes`, `open_read`, `open_read_known_size` range, `stat`, `delete_prefix`, `presign_put`, `presign_get`, uniform chunk test) against `LocalFS`, S3-compatible emulator (MinIO/LocalStack), Azurite (Azure Blob emulator), and GCS mock (`fake-gcs-server`). |
| **Compute Executor (`worker-once`)** | 4. Run `--mode worker-once --job-id <id>` integration test against a queued video: confirm single-job claim, full transcode -> upload -> ready -> clean exit code `0`; verify double-execution of same `--job-id` when already `ready` exits idempotently (`0`) without overwriting published artifacts! |
| **Queue & OIDC Auth** | 5. Wire mock JWKS HTTP server with rotating RSA `kid`s: verify valid OIDC JWT authenticates with mapped `tenant_id` claim, expired/wrong-aud/unknown-kid tokens return `401`, and JWKS refreshes automatically on key rotation.<br>6. Test SQS/Redis broker dispatch with duplicate message delivery -> DB CAS fences double-transcode safely! |
| **Remux & Encryption** | 7. Verify compatible H.264/AAC input with `remux_if_compatible` bypasses re-encode (`~10x` speedup verified by mock transcoder spy vs packager spy).<br>8. Verify AES-128 packaged manifest includes `#EXT-X-KEY` URI and plays cleanly when valid key is served. |

---

## 3. Audit Plan (Phase 3 Gate)

* [ ] **Pure Hexagonal Core Audit:** Inspect `crates/stream-core/Cargo.toml` — zero cloud SDK dependencies (`aws-sdk`, `azure_*`, `google_*`, `kube`, `redis`, `sqlx`). Core Box depends only on pure Rust traits and value types.
* [ ] **LSP Interchangeability Audit:** Verify swapping `Local -> S3 -> R2 -> Azure Blob -> GCS` or `SQL -> SQS -> NATS` requires **zero** edits to `stream-api` routes or `stream-worker` orchestrator logic.
* [ ] **Secret & Export Audit:** Export manifest via `GET /v1/admin/manifest` and verify zero plaintext secrets appear; confirm `Apply Manifest` logs an `audit_events` entry and preserves backward playback for all legacy videos.
* [ ] **Feature-Flag Binary Size & Build Audit:** Ensure cloud adapters (`sqs`, `eks`, `azblob`, `gcs`, `kms`) compile cleanly both `--no-default-features` (lean EC2/edge binary) and `--all-features` (full enterprise bundle).
* [ ] **Final Workspace CI Gate:** `node --check web/app.js`, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --all-features`.
