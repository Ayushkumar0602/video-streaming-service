# Production "Core Box + External Attachments" Engineering Plans

**Goal:** Evolve the streaming service from a strong single-node / early multi-tenant engine into an enterprise-grade, multi-cloud, zero-waste **Core Box + Pluggable Attachments** platform suitable for external developer teams deploying on **EC2, ECS, EKS, Cloudflare, Azure, GCP, or bare-metal**.

---

## Core Engineering Mandates (Non-Negotiable)

Every phase in this folder enforces strict **SOLID + Hexagonal (Ports & Adapters) + Zero-Cost Data Plane** rules:

| Principle | Strict Enforcement Rule in Code |
| :--- | :--- |
| **Single Responsibility (SRP)** | API handlers parse/auth/translate HTTP only; `stream-worker` orchestrates leases/pipelines only; `stream-storage` reads/writes bytes only; `stream-media` shells media tools only; `stream-core` holds pure traits, domain models, and invariants. |
| **Open/Closed (OCP)** | Adding Azure Blob, GCS, SQS, EKS Jobs, CloudFront signing, or KMS providers **never** modifies routes (`uploads.rs`, `streams.rs`) or worker orchestration (`orchestrator.rs`). All selection routes through trait registries. |
| **Liskov Substitution (LSP)** | Every `StorageBackend`, `EdgeUrlSigner`, `SecretCipher`, `JobDispatcher`, `MetadataStore`, and `JobQueue` implementation MUST preserve identical semantics (idempotency, `CoreError` mapping, atomic transitions, cancellation checks). |
| **Interface Segregation (ISP)** | Split fat traits: don't force `EdgeUrlSigner` to know storage internals, don't force `SecretCipher` to know SQL schemas, and split `StorageResolver` (read-only backend lookup) from `StorageProfileAdminStore` (mutating control plane). |
| **Dependency Inversion (DIP)** | High-level `stream-api` and `stream-worker` depend **exclusively** on `stream-core` traits (`Arc<dyn ...>`). Concrete SDKs (`opendal`, `aws-sdk`, `sqlx`, `reqwest`, `kube`) stay confined behind composition roots (`stream-server` / adapter crates). |
| **Zero-Proxy Data Plane** | Client media bytes and viewer video segments must **never** bounce unnecessarily through API servers when an object store/CDN attachment supports direct presigned/signed transfers. |
| **Secret Safety** | No raw provider credential (`secret_access_key`, signing private key, DB password) may appear in `Debug` output, logs/tracing, API GET responses, SQLite plaintext columns, or unencrypted disk JSON. |

---

## Phase Map

| Phase | Document | Primary Outcome |
| :--- | :--- | :--- |
| **Phase 0** | [phase-0-zero-waste-io-and-observability.md](./phase-0-zero-waste-io-and-observability.md) | Fix 64 KiB S3 download bottleneck (100x faster R2 pull), direct presigned uploads, zero-hop `UploadPartCopy` `tus` assembly, `delete_raw_after_ready` lifecycle, and sub-stage worker progress (`downloading`, `probing`, `encoding`, `packaging`, `uploading`). |
| **Phase 1** | [phase-1-edge-offload-and-security-hardening.md](./phase-1-edge-offload-and-security-hardening.md) | Real `EdgeUrlSigner` adapters (S3/R2 Presigned GET, CloudFront, Cloudflare Token/HMAC, Azure SAS) so API servers never proxy playback; KMS/AEAD secret encryption; mandatory admin bootstrap auth + audit log; socket-level anti-rebinding SSRF pinning. |
| **Phase 2** | [phase-2-cluster-control-plane-and-disk-safety.md](./phase-2-cluster-control-plane-and-disk-safety.md) | Eliminate single-node `./data/r2-runtime.json`: DB-backed encrypted `storage_profiles` (per-tenant BYOS), Postgres `LISTEN/NOTIFY` / Redis cross-pod hot-reload + cache invalidation + distributed rate limiting, free-disk staging watermarks, and S3/R2 orphan multipart reaper. |
| **Phase 3** | [phase-3-pluggable-box-manifest-and-multi-cloud.md](./phase-3-pluggable-box-manifest-and-multi-cloud.md) | Complete **"Core Box + Attachment Manifest"** (`stream-manifest.yaml` & Admin Control UI): Azure Blob + GCS OpenDAL adapters, pluggable `ComputeExecutor` (`local`, `ecs_task`, `eks_job`, `remote_worker`, `external_api`), external brokers (`SQS`/`Redis Streams`/`NATS`), OIDC auth, and CENC/AES-128 media encryption hooks. |

---

## Global Pre-Merge Gate (Required for Every Phase)

No phase PR merges unless **all** pass cleanly after final edit:
1. `cargo fmt --all -- --check`
2. `cargo clippy --workspace --all-targets -- -D warnings`
3. `cargo test --workspace` (unit + integration + negative security + concurrency tests)
4. `node --check web/app.js` + DOM ID consistency check + browser verification
5. Phase-specific **Audit Plan** sign-off (DIP check, bandwidth/cost hop check, secret redaction check, failure/crash recovery check).
