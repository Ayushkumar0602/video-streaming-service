# Executive Production-Readiness Review — `video-streaming-service`

- **Repository:** `Ayushkumar0602/video-streaming-service`
- **Audited Commit:** `fbd28b7` (`fix(p2): harden diagnostics quoted header scrubbing and RFC 7239 Forwarded comma splitting`)
- **Codebase Scope:** ~149k total Rust LOC (~96.5k LOC across 11 crate `src/` trees), 35 SQL migrations (21 SQLite + 14 PostgreSQL), ~10k LOC Web/Admin JS, 14 `usage-docs/` guides, `Dockerfile`, Compose stacks, scripts, and example Python worker.
- **Target Goal:** Highly optimized, multi-tenant, multi-cloud/multi-infra production video streaming service with strong security, high scalability, and best-in-class cost efficiency.

## Executive Verdict

The repository demonstrates strong architectural intent—clean three-plane binary separation (`control-plane`, `playback`, `worker`), socket-level SSRF/DNS-rebinding defenses, AST-level YAML interpolation in `streamctl`, disciplined frontend XSS escaping, and automated docs-parity/UI test suites (25/25 Node tests and `verify_docs_parity.py` pass at `fbd28b7`).

However, **the service is not yet production-ready** for external multi-tenant, high-scale, or multi-infrastructure deployment. Several P0 defects break hardened three-plane deployments out of the box, introduce multi-tenant privilege/lease-bypass risks, stall PostgreSQL write paths at scale, hang `OpenDalStorage` on slow endpoints, and stall push-based serverless topologies.

## Executive Readiness Scorecard

| Review Dimension | Rating | Primary Blockers Verified at `fbd28b7` | Detailed Report |
| --- | --- | --- | --- |
| **Security & Auth** | Critical | Shared worker control/webhook secret conflation; lease bypass on per-job worker callbacks; OIDC `tenant_claim` fallback; unauthenticated-role `GET /v1/storage/profiles`; static AES-128 IV; missing FFmpeg memory/CPU/disk rlimits | `03-security-audit-and-parameters.md` |
| **Scalability, DB & Queue** | Critical | Full-table scan + 2 correlated subqueries on every quota write (`ensure_tenant_counter_*`); global `FOR UPDATE` stall in quota reconciliation; unfenced `dispatch_generation` (ABA); SQLite `ImmediateTx::commit` leak; `sqlx 0.8` silent `PgListener` reconnect; Redis Streams `read_conn` mutex & `select!` teardown | `05-scalability-database-and-queue-audit.md` |
| **Multi-Infra Claims** | High Risk | Hardened `:8080` vs `:9090` 404 breakage in Compose/K8s; unbootable `streamctl` blueprints; no GPU drivers in official `worker` image; K8s Jobs lack GPU/Spot tolerations/affinity; `worker-http` synchronous blocking breaks API Gateway/Lambda; push-only `pending` job stall | `02-multi-infra-and-deployment-audit.md` |
| **Storage, BYOS, KMS & Edge** | High Risk | Zero HTTP timeouts on `OpenDalStorage`; 26s+ `AwsCredentialChain` write-lock stall; Azure Blob concurrent multipart block-ID corruption; `NoopDevCipher` loopback bypass; Cloudflare HMAC cross-host replay; eager per-profile connection pool explosion | `06-storage-byos-kms-and-edge-audit.md` |
| **`streamctl` & Manifests** | High Risk | `${STREAM_*}` default allowlist exfiltrates control-plane secrets; `tls_insecure` inherited across `--server` override; no `deny_unknown_fields`; unvalidated manifest subtrees; `redacted()` leaks DB/Redis URLs; non-atomic apply/rollback | `04-streamctl-and-manifest-audit.md` |
| **Media & Network Protocols** | High Risk | Shaka rejects AES-128 (silently drops DASH + switches to MPEG-TS); broken `LiveSlidingWindow`; chunked PTS/CFR A/V drift; `complete_upload` 409 permanent wedge; `ManifestInflightGuard` double-remove race; RFC 9110 Range & DASH `<BaseURL>` query bugs | `07-media-protocols-and-worker-plane-audit.md` |
| **Cost Effectiveness** | Medium-High | Uncalibrated NVENC/VAAPI/VideoToolbox bitrates (+20–50% CDN egress); N× audio duplication in FFmpeg fallback; 4×–5.5× local disk amplification; orphaned `tmp_chunks/` & un-aborted S3 multiparts; dead `remux_if_compatible` on multi-rung ladders | `08-cost-effectiveness-audit.md` |
| **Service Claims & Docs** | Medium-High | Contradictory `:8080` vs `:9090` docs; self-canceling `cluster.yaml` flags (`direct_segment_uris` + `suppress_unsigned_direct_urls`); wrong webhook enum (`signed_execution_envelope`); hardcoded AWS Account ID in `usage-docs/01`; 7 bugs in example Python worker | `01-service-claims-and-docs-parity.md` |
| **Code Design (LLD)** | Medium | 65+-method `MetadataStore` god trait with fail-open no-op defaults; `OsStagingDiskProbe` POSIX `statvfs` bug; 14.7k LOC SQLite/Postgres duplication; `dispatch/aws_creds.rs` zeroize drift; 6 monolithic 2.5k–3.7k LOC files; sync `std::fs` on Tokio threads | `09-code-design-and-lld-review.md` |

## Genuine Engineering Strengths Worth Preserving

1. **Socket-Level SSRF & DNS-Rebinding Defense (`stream-core/src/config.rs:2608-2958`, `stream-storage/src/ssrf.rs:19-119`)**: Pre-connect IP validation across IPv4, IPv6, NAT64, IPv4-mapped/compatible, and non-canonical literals, unconditional cloud IMDS blocking (AWS/GCP/Azure/Alibaba + IPv6 `fd00:ec2::/32`), `redirect::Policy::none()`, and `.no_proxy()`.
2. **AST-Level YAML Env Interpolation (`streamctl/src/loader.rs:382-604`)**: Expands placeholders strictly inside string scalars, rejects mapping-key placeholders, blocks anchor/alias bombs with depth/node/byte budgets, and redacts resolved values in error strings.
3. **Atomic Secret File Hygiene (`streamctl/src/config.rs:193-251, 346-405`, `commands.rs:1193-1238`)**: Uses `create_new(true)` with `0o600`, `sync_all()`, atomic rename, and FD-level mode/size checks.
4. **Anti-Enumeration Tenant Isolation & Constant-Time Verification (`stream-core/src/ports.rs:366-393`, `domain.rs:1172`)**: Cross-tenant lookups return `NotFound` rather than `Forbidden`; lease-bound job token verification uses `subtle::ConstantTimeEq`.
5. **RAII Storage Cleanup & Upload Locking (`stream-storage/src/upload.rs:51-105`, `multipart.rs:25-88`)**: `PutStreamAbortGuard`, `AbortOnDropWriter`, `UploadLockRegistry` strong-count eviction, S3 `200 OK` `<Error>` detection, and strict ETag XML sanitization.
6. **Frontend XSS Discipline (`web/app.js`, `web/admin/js/*`)**: Zero unescaped `innerHTML` sinks across Studio and Admin UIs, verified by 25 passing Node unit/security tests.

## Prioritized Remediation Roadmap

### P0 — Production Blockers (Must Fix Before External Traffic)

1. **Worker Auth & Lease Fencing (`stream-api`, `stream-queue`, `stream-worker`)**
   - Remove `STREAM_DISPATCH_WEBHOOK_SECRET` from `resolve_worker_control_secrets` (`internal_workers.rs:254-296`).
   - Require lease-bound `job_token` on all per-job callbacks (`/v1/internal/workers/jobs/{id}/*`); reject shared `ControlSecret` on per-job routes.
   - Add `dispatch_generation` to `TranscodeJob` and enforce `(claimed_by, attempts, dispatch_generation)` on `heartbeat_checked`, `complete`, `fail_with_options`, `release_lease_with_delay`, `finalize_leased_video_artifacts`, `enqueue_chunk_fanout`, and `try_complete_chunk_and_enqueue_stitch`.
   - Self-fence `RunnerHeartbeatGuard` against local `lease_secs` expiry and block `cleanup_partial_uploads`/`fail` when lease is lost (`media_runner.rs:2524-2689`, `control_client.rs:1899-2173`).
   - Add bounded replay protection (nonce/signature + `jti` TTL cache) to `/invoke` and `SignedExecutionEnvelope`.

2. **Multi-Tenant Auth, HTTP Security & `streamctl` (`stream-http-core`, `stream-api`, `streamctl`)**
   - Fix OIDC `oidc_tenant_claim` fallback and named-field lookup (`auth.rs:140-151, 723-730`).
   - Add `require_admin_access` to `GET /v1/storage/profiles` (`storage.rs:320-339`) and force `frame-ancestors 'none'` on `/admin/*` (`common.rs:565-594`).
   - Fix rightmost-trusted proxy header parsing (`X-Forwarded-For`, `Forwarded`, `X-Forwarded-Proto`, `X-Forwarded-Host`) and `ManifestInflightGuard` double-remove race (`cache.rs:228-248`).
   - Restrict `streamctl` default env interpolation from `STREAM_*` to `STREAM_MANIFEST_*` (`loader.rs:100-102`) and stop inheriting `tls_insecure`/tokens from `current_context` when `--server` is overridden (`streamctl/src/config.rs:289-340`).

3. **Database, Queue & Control Bus Scalability (`stream-metadata`, `stream-queue`)**
   - Add fast-path `SELECT 1` existence check + sargable backfill to `ensure_tenant_counter_*` (`postgres.rs:4488-4529`, `lib.rs:4695-4733`).
   - Replace global `FOR UPDATE` in `reconcile_tenant_usage_counters_once` with per-tenant batched CTE reconciliation (`postgres.rs:3220-3272`).
   - Add `LIMIT 100 FOR UPDATE SKIP LOCKED` to the expired-lease sweeper (`stream-queue/src/postgres.rs:910-939`).
   - Roll back SQLite `ImmediateTx::commit` on error (`stream-metadata/src/lib.rs:5676-5683`, `stream-queue/src/lib.rs:1315-1322`).
   - Fix `sqlx 0.8` `PgListener::try_recv()` reconnect detection and emit wildcard invalidations for `ApiKeyRevoked`, `VideoInvalidated`, and `VideoCancelled` (`control_bus.rs:108-147`).
   - Replace single `read_conn` mutex and `select!`-cancelled `XREADGROUP BLOCK` in `RedisStreamsBroker` (`broker.rs:707-708, 1681-1713`).

4. **Storage Transport, Credentials & Cipher (`stream-storage`, `stream-core`)**
   - Add `connect_timeout` + `read_timeout` + `tcp_keepalive` to `build_ssrf_safe_http_client` (`ssrf.rs:39-55`).
   - Move `AwsCredentialChain` network refresh out of `cache.write().await` behind a single-flight mutex with stale-while-revalidate fallback (`aws_creds.rs:223-260`).
   - Fix Azure Blob concurrent multipart block-ID collisions (`factory.rs:251-318`).
   - Close `NoopDevCipher` loopback bypass (`cipher.rs:416-426`).
   - Fix `OsStagingDiskProbe` POSIX `f_frsize` calculation (`ports.rs:2164, 2194`) and eliminate silent fail-open trait defaults.

5. **Deployment, Multi-Infra & Media Sandboxing (`Dockerfile`, Compose, `blueprints.rs`, `stream-media`, `stream-worker`)**
   - Fix `:8080` → `:9090` hardened worker control routing in `docker-compose.production.yml:186`, `usage-docs/12`, and `streamctl` blueprints; fix `docker-compose.yml:15, 19` `tmpfs` OOM trap.
   - Add a `pending_job_dispatch_sweep` in `MaintenanceCoordinator` so push-only ECS/EKS/serverless topologies never stall jobs in `pending` (`dispatch/mod.rs:344-399`, `maintenance.rs:87-149`).
   - Enforce `RLIMIT_AS`/`RLIMIT_FSIZE`/`RLIMIT_CPU`/`RLIMIT_NPROC` in FFmpeg `pre_exec`, disarm `pg_handle` *after* pipe drain, validate `VAAPI_DEVICE` & `output_dir`, and deduplicate `dispatch/aws_creds.rs` to restore `Zeroize`.
   - Fix `complete_upload` size-mismatch `409` wedge (`uploads.rs:1597-1603`) and enforce upload size/quota bounds on presigned/multipart routes.
   - Ship a dedicated `worker-gpu` Dockerfile stage (or correct GPU container claims in `README.md`/`usage-docs/10`).

### P1 — High-Priority Reliability, Protocol & Cost Hardening

- **Media & Protocols:** Fix distributed chunking PTS/CFR A/V drift, cancel sibling chunks on permanent failure, reap orphan `tmp_chunks/`, fix `LiveSlidingWindow`, emit accurate RFC 8216 `BANDWIDTH`/`AVERAGE-BANDWIDTH`/`FRAME-RATE`, demux audio in FFmpeg fallback, fix DASH `<BaseURL>` query rewriting and WebVTT cue-ID corruption, and replace static AES-128 IV + add key versioning (`kid`).
- **Infra Parity:** Add `tolerations`, `affinity`, and `nvidia.com/gpu` to `KubernetesJobTemplate`; align `activeDeadlineSeconds` with `transcode_timeout_secs`; add async `lambda:InvokeFunction` (`InvocationType: Event`) or `202 Accepted` decoupling for `worker-http`; fix ECS throttling retry & Spot fallback error reporting.
- **Storage & Scale:** Convert `ClusterStorageResolver` to lazy bounded LRU with 2 shared process-wide `reqwest::Client` pools; bind `scheme://host` in `CloudflareHmacSigner`; wire `s3_virtual_host_style` into OpenDAL; fix GCS empty `access_key_id` validation; harden KMS error truncation and `KeyId` pinning.
- **API & Ops:** Deduct pre-auth IP rate-limit token before JWT/OIDC verification; throttle `/abr-config`, `/watch/{id}`, `/healthz/ready`, `/metrics`; serialize manifest apply/batch/rollback and persist before broadcasting `ClusterEvent`; scrub stdout logs; remove `sessionStorage` admin token persistence and restrict arbitrary `apiBase` in Web/Admin UIs.
- **Cost:** Calibrate NVENC/QSV/VAAPI/VideoToolbox/x264 quality presets, enable top-rung remux on multi-rung ladders, raise chunked disk headroom to 5× while deleting `src/chunk_*.mkv` eagerly, and fix `deletion.rs` multipart abort on missing session.

### P2 — Structural LLD, Compliance & Hygiene

- Add `#[serde(deny_unknown_fields)]` across `AppConfig` and manifest structs; validate all manifest subtrees and reconcile `v1alpha1`/`v1alpha2` overlapping fields; refactor flat `ComputeAttachmentSpec` into tagged provider enums.
- Split `MetadataStore` into bounded-context traits; consolidate 14.7k LOC of duplicated SQLite/Postgres logic; decompose 2.5k–3.7k LOC monolithic route/runner/UI files; offload blocking `std::fs`/`statvfs` calls off Tokio worker threads; cache `ffmpeg`/`packager` capability probes in `OnceLock` and consolidate 4–5 `ffprobe` calls into one.
- Fix RFC 9110 `Range`/`If-Range` edge cases, fix `examples/custom-python-worker/worker.py` (7 bugs), scrub hardcoded AWS Account ID from `usage-docs/01:61`, and strengthen `scripts/verify_docs_parity.py`.

## Index of Report Files (`analaysy-docs/`)

| File | Focus Area |
| --- | --- |
| `00-executive-summary-and-roadmap.md` | Executive scorecard, strengths, and P0/P1/P2 roadmap |
| `01-service-claims-and-docs-parity.md` | Service claims matrix, docs parity gaps, scripts & Python worker audit |
| `02-multi-infra-and-deployment-audit.md` | Multi-infra topology validation, Dockerfile/Compose & blueprints audit |
| `03-security-audit-and-parameters.md` | AuthN/AuthZ, worker tokens, crypto, hardened config, HTTP/CSP, UI, FFmpeg sandbox |
| `04-streamctl-and-manifest-audit.md` | `streamctl` security, YAML manifest schema, rollback atomicity & multi-infra redesign |
| `05-scalability-database-and-queue-audit.md` | DB query plans, lock contention, lease fencing, SQLite/PG safety, Redis & LISTEN/NOTIFY |
| `06-storage-byos-kms-and-edge-audit.md` | Multi-cloud BYOS parity, Edge CDN signing, KMS/Cipher, AWS creds & SSRF/timeouts |
| `07-media-protocols-and-worker-plane-audit.md` | HLS/DASH/CMAF, chunking drift, HTTP/TUS/Range/MPD/WebVTT, singleflight & worker split-brain |
| `08-cost-effectiveness-audit.md` | Encoder egress calibration, audio/disk amplification, orphan leaks & API/KMS call reduction |
| `09-code-design-and-lld-review.md` | SOLID/ISP trait design, fail-open defaults, duplication, async hygiene & modularity |
