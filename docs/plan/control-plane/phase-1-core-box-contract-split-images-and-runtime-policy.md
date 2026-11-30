# Phase 1: Pure Software Box — Modular Manifests, Rollback Sync, On-Demand `--claim-next` Worker & Split Images

> **Goal:** Fix existing manifest/rollback reconciliation bugs, introduce modular multi-document resource parsing (`DeploymentManifest` + independent `StorageProfile`, `RuntimePolicy`, `DispatchPolicy`), add stateless `--mode worker-once --claim-next` execution, enforce AES-128 key parity, and package separate `control-plane` and `worker` container targets with zero hardcoded infrastructure.

**Spec Reference:** [Control Plane Master HLD](./README.md)

---

## Global Constraints
- `crates/stream-core` MUST remain free of SQL, HTTP client, and cloud vendor SDK crates.
- Zero plaintext secrets (`secret_access_key`, `bearer_token`, signing keys) stored in `deployment_manifests.manifest_yaml`, `runtime_policies`, or logs; always redact to `secret://profile/<id>`.
- Both SQLite (`0011_runtime_policies.sql`) and PostgreSQL (`0004_runtime_policies.sql`) migrations MUST preserve 100% schema parity.
- Existing `DeploymentManifest` (`streamstudio.io/v1alpha1`) YAML format remains 100% backwards compatible.

## Review Focus (Top 5 Edge Cases & Failure Modes)
1. **Non-secret manifest edit silently skipped:** Updating `delete_raw_after_ready: true` or `is_default_upload: true` on an existing `StorageProfile` with `secret_ref: secret://profile/<id>` (omitting `secret_access_key`) MUST update metadata attributes while preserving the existing encrypted ciphertext in `storage_profiles`.
2. **Stale cluster state after `rollback_manifest`:** Rolling back to manifest version `N` MUST reconcile `storage_profiles` + active `RuntimePolicy`, refresh `storage_resolver`, and broadcast `ClusterEvent::StorageProfileChanged` + `RuntimePolicyChanged` over `ClusterControlBus` so peer API/worker pods sync immediately.
3. **Concurrent on-demand `--claim-next` workers on idle/sparse queue:** Two containers booted with `--mode worker-once --claim-next` on a single queued job MUST atomically lease the job (`claim_next`): winner processes & exits `0`; loser finds queue empty and exits `0` cleanly (never loops forever, never returns crash exit code).
4. **AES-128 key mismatch between `control-plane` and `worker` images:** Workers running `encryption_mode = "aes-128"` MUST derive keys using `STREAM_MASTER_KEY` (never falling back to an ephemeral/mismatched API `admin_bootstrap_token`). Missing shared key with `aes-128` active MUST fail fast at boot with a clear validation error.
5. **Partial multi-document YAML stream with 1 invalid resource:** Applying a multi-doc `---` YAML bundle containing 3 valid resources and 1 invalid resource MUST fail during preflight validation **before mutating any database row** (atomic all-or-nothing batch semantics).

---

## File Structure

| Action | File | Responsibility |
| :--- | :--- | :--- |
| Modify | `crates/stream-core/src/manifest.rs` | Add modular `ManifestResource` enum (`DeploymentManifest`, `StorageProfile`, `RuntimePolicy`, `DispatchPolicy`), `parse_manifest_stream(&str)` for multi-doc `---` YAML, validation, and redaction. |
| Modify | `crates/stream-core/src/domain.rs` & `crates/stream-core/src/ports.rs` | Add `RuntimePolicySnapshot`, `ClusterEvent::RuntimePolicyChanged`, and `MetadataStore` / `StorageProfileRegistry` non-secret update methods (`update_profile_metadata`). |
| Create | `crates/stream-metadata/migrations/0011_runtime_policies.sql` & `migrations_postgres/0004_runtime_policies.sql` | Durable DB table `runtime_policies` storing hot-reloadable media defaults, OIDC/auth parameters, and compute dispatch trigger policy. |
| Modify | `crates/stream-metadata/src/lib.rs` & `postgres.rs` | Implement `get_runtime_policy`, `upsert_runtime_policy`, and Postgres `NOTIFY` emission for `RuntimePolicyChanged`. |
| Modify | `crates/stream-storage/src/cluster.rs` | Support updating non-secret profile fields when `secret_ref == "secret://profile/<id>"` is preserved; notify `ClusterControlBus`. |
| Modify | `crates/stream-api/src/routes/manifest.rs` & `state.rs` | Add `POST /v1/admin/manifests/batch` (multi-doc apply/dry-run/prune), fix `reconcile_manifest_profiles` non-secret updates, fix `rollback_manifest` live sync + bus broadcast, and add live `RuntimePolicyCache` synced by control bus. |
| Modify | `crates/stream-server/src/main.rs` & `crates/stream-server/src/lib.rs` | Add `--claim-next` CLI flag for `ServerMode::WorkerOnce`; enforce strict `STREAM_MASTER_KEY` check for `aes-128`; wire dynamic `RuntimePolicy` reads in API & worker. |
| Modify | `Dockerfile` & `.dockerignore` | Multi-stage targets: `control-plane` (lightweight API + `/admin`), `worker` (FFmpeg + Shaka Packager + worker binary), and `all-in-one`. |

---

## Bite-Sized Implementation Tasks

### Task 1: Modular Multi-Document Manifest Schema in `stream-core`
* **Interfaces:**
  * Produces: `pub enum ManifestResource { Deployment(Box<PlatformManifestV1>), StorageProfile(Box<StorageProfileResource>), RuntimePolicy(Box<RuntimePolicyResource>), DispatchPolicy(Box<DispatchPolicyResource>) }`
  * Produces: `pub fn parse_manifest_stream(raw: &str) -> CoreResult<Vec<ManifestResource>>`
* **Steps:**
  1. Write failing unit tests in `crates/stream-core/src/manifest.rs` verifying multi-document `---` YAML parsing, unknown `api_version`/`kind` rejection, and `secret_ref` preservation on `.redacted()`.
  2. Run `cargo test -p stream-core manifest` -> confirm failure.
  3. Implement `ManifestResource` variants, `parse_manifest_stream`, and strict validation (SSRF check on endpoints/webhooks, non-empty `metadata.name` / `id`).
  4. Verify `cargo test -p stream-core` passes.

### Task 2: Non-Secret Profile Reconciliation & Full Rollback Live Sync
* **Interfaces:**
  * Consumes: `StorageProfileRegistry::upsert_profile`
  * Produces: `StorageProfileRegistry::update_profile_settings(&self, id: &str, update: StorageProfileSettingsPatch) -> CoreResult<StorageProfileSummary>`
* **Steps:**
  1. Write failing integration tests in `crates/stream-api/tests/phase3_manifest_and_oidc_tests.rs`:
     * `apply_manifest_preserves_secret_ref_when_updating_flags` (omits plaintext `secret_access_key`, toggles `delete_raw_after_ready: true`, verifies DB & resolver reflect `true` and R2 credentials still verify).
     * `rollback_manifest_resyncs_storage_profiles_and_broadcasts_control_bus` (applies v1 -> applies v2 modifying `is_default_upload` -> rolls back to v1 -> asserts default profile & `ClusterControlBus` event match v1).
  2. Implement `update_profile_settings` in `ClusterStorageResolver` (`crates/stream-storage/src/cluster.rs`), update `reconcile_manifest_profiles`, and call full reconciliation + `ClusterEvent::StorageProfileChanged` inside `rollback_manifest` (`crates/stream-api/src/routes/manifest.rs`).
  3. Run integration tests and verify pass.

### Task 3: Hot-Reloadable `RuntimePolicy` Table & Multi-Resource Batch Endpoint
* **Interfaces:**
  * Produces: `RuntimePolicySnapshot { media: MediaDefaultsSpec, auth: AuthIdpAttachmentSpec, dispatch: DispatchPolicySpec, version: i64 }`
  * Produces: `POST /v1/admin/manifests/batch` (`dry_run: bool`, `prune: bool`, raw multi-doc YAML/JSON array)
* **Steps:**
  1. Write failing SQLite + Postgres parity tests for `upsert_runtime_policy` / `get_runtime_policy`, plus API test `batch_apply_is_atomic_on_invalid_third_doc` (invalid 3rd doc leaves doc 1 & 2 unpersisted).
  2. Add migrations (`0011_runtime_policies.sql`, `0004_runtime_policies.sql`) and `ClusterEvent::RuntimePolicyChanged` control-bus listener.
  3. Wire `POST /v1/admin/manifests/batch` to pre-validate all resources, optionally prune stale profiles with active-video safety check (`409 Conflict` if referenced by live non-deleted videos unless forced), reconcile transactionally, and broadcast invalidation.
  4. Verify worker `PipelineOrchestrator` reads active `media` defaults (`profiles`, `remux_if_compatible`, `encryption_mode`) at job claim time rather than static boot config alone.

### Task 4: Stateless On-Demand Worker (`--claim-next`) & Strict AES-128 Key Guard
* **Interfaces:**
  * CLI flag: `--claim-next` on `stream-server --mode worker-once` (`STREAM_CLAIM_NEXT=true`)
  * `PipelineOrchestrator::execute_next_job(&self, worker_id: &str) -> CoreResult<Option<String>>`
* **Steps:**
  1. Write failing tests in `crates/stream-server/src/lib.rs`:
     * `worker_once_claim_next_processes_one_job_and_exits_cleanly`
     * `worker_once_claim_next_exits_ok_when_queue_empty`
     * `aes128_mode_rejects_ambiguous_bootstrap_fallback_on_non_loopback`
  2. Implement `execute_next_job`, wire `--claim-next` in `main.rs` & `lib.rs`, and tighten `resolve_aes128_derivation_secret` so `aes-128` requires explicit shared `STREAM_MASTER_KEY` (or explicit `[transcoder]` / `[auth]` key) rather than diverging ephemeral bootstrap tokens.
  3. Run tests and verify pass.

### Task 5: Multi-Target Split Container Images (`Dockerfile`)
* **Steps:**
  1. Refactor [Dockerfile](file:///Users/ayushjaiswal/Desktop/video-streaming-service%20/Dockerfile) into clean multi-stage targets:
     * `builder` (compiles `stream-server` + `streamctl`)
     * `control-plane` (minimal `debian:bookworm-slim` + `ca-certificates` + `curl` + `stream-server` + `/app/web`; `CMD ["--mode", "api"]`; **zero FFmpeg/Shaka**)
     * `worker` (minimal `debian:bookworm-slim` + `ffmpeg` + `packager` + `ca-certificates` + `stream-server`; `CMD ["--mode", "worker"]`; **zero web assets**)
     * `all-in-one` (full bundle for single-VM EC2)
  2. Verify image builds cleanly on Docker (`docker build --target control-plane` & `--target worker`), check size delta & binary `ldd`/smoke `--help`.

---

## Testing & Verification Plan
* **Unit Tests:** Multi-doc YAML parsing, malformed indentation/BOM/empty stream docs, redaction round-trips.
* **Integration & Concurrency Tests:** Two concurrent `--claim-next` futures racing on 1 SQLite/Postgres job (`1` processed, `1` clean `None` exit); rollback live state verification; atomic batch abort on invalid document #3.
* **Security & Cost Verification:** Verify zero secrets in `deployment_manifests` and `audit_events`; verify `control-plane` image contains neither `ffmpeg` nor `packager`.

## Senior Audit & Review Checklist
- [ ] `crates/stream-core/Cargo.toml` unchanged (zero vendor/HTTP/SQL deps).
- [ ] `rollback_manifest` updates both DB revision AND live `StorageResolver` + `RuntimePolicy` + `ClusterControlBus`.
- [ ] `--mode worker-once --claim-next` exits code `0` whether queue had 1 job or 0 jobs, and flushes webhook outbox before exit.
- [ ] Non-secret updates on `StorageProfile` never wipe or overwrite stored encrypted credentials.
- [ ] `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, `--no-default-features` & `--all-features` pass 100%.
