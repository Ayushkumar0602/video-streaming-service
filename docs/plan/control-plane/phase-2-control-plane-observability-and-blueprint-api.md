# Phase 2: Control-Plane Monitoring, Bucket CORS Probe, Push-Dispatch Outbox, Isolated Admin Port & Blueprint Generator

> **Goal:** Equip the Control Plane with real operational monitoring (`GET /v1/admin/overview` + job controls), automated playback CORS/Range bucket validation, non-blocking `ComputeExecutor` dispatch triggers for on-demand workers, optional dedicated admin network listener (`admin_listen_addr`), and a zero-hardcoding Setup Blueprint API (`GET /v1/admin/blueprints/{target}`).

**Spec Reference:** [Control Plane Master HLD](./README.md) · **Depends On:** Phase 1

---

## Global Constraints
- Control-plane overview queries MUST remain bounded (`O(1)` aggregated counts + `LIMIT <= 200` job slices) so monitoring endpoints never lock SQLite/Postgres on large libraries.
- `ComputeExecutor` push dispatch (K8s Job, ECS RunTask, External Webhook) MUST never block or fail `POST /v1/uploads/{id}/complete`; dispatch asynchronously via durable outbox or non-blocking retry queue with SSRF DNS pinning.
- Playback CORS checks MUST use the exact origin & `Range: bytes=0-63` path browsers use so `fragLoadError` misconfigurations are caught upfront before viewers hit play.
- Blueprint generators (`docker-compose`, `k8s-scaledjob`, `ecs-fargate`, `systemd`, `env`) MUST NOT inject hardcoded endpoints/secrets — they emit clean placeholders (`${STREAM_MASTER_KEY}`, user's configured DB mode & active storage profile IDs).

## Review Focus (Top 5 Edge Cases & Failure Modes)
1. **Slow/dead external K8s or Webhook endpoint blocking upload finalization:** If a user enables `DispatchPolicy` (`external_webhook` or `eks`) and that endpoint times out (`15s`), `POST /v1/uploads/{id}/complete` MUST still commit the durable job and return `200 OK`, recording dispatch retries safely in the outbox.
2. **R2/S3 bucket passes CRUD PUT/GET/DELETE test yet fails browser playback with `fragLoadError`:** Signed `reqwest` server calls ignore CORS headers; the new `verify-playback` probe MUST explicitly send `OPTIONS` + `GET` with `Origin` + `Range` and assert `Access-Control-Allow-Origin` and `Content-Range` exposure (giving the exact missing CORS rule if absent).
3. **Admin overview endpoint abused by non-admin viewer/tenant token:** Unprivileged tenant tokens MUST receive `403 Forbidden` on `/v1/admin/overview`, `/v1/admin/jobs*`, and `/v1/admin/blueprints/*`; non-loopback binds without auth MUST fail closed (`401`).
4. **Job retry/cancel race with active leased worker:** Calling `POST /v1/admin/jobs/{id}/retry` on a `running` job with an active heartbeat MUST return `409 Conflict` (only `failed` / `cancelled` jobs can be reset to `queued`).
5. **Admin listener port misconfiguration (`admin_listen_addr == server.host:port`):** Config validation MUST reject duplicate bind sockets cleanly at startup rather than panicking mid-boot.

---

## File Structure

| Action | File | Responsibility |
| :--- | :--- | :--- |
| Modify | `crates/stream-core/src/domain.rs`, `ports.rs`, `config.rs` | Add `AdminOverviewSnapshot`, `JobQueueSummary`, `CostOptimizationHint`, `PlaybackProbeReport`, `[security].admin_listen_addr`, and `DispatchOutbox` support. |
| Modify | `crates/stream-metadata/src/lib.rs` & `postgres.rs` | Implement `get_admin_overview(&self, now)` (aggregated SQL counts for queued/running/failed/oldest age/expired uploads/storage stats) and `list_jobs` / `retry_job`. |
| Create | `crates/stream-api/src/routes/admin_ops.rs` | `GET /v1/admin/overview`, `GET /v1/admin/jobs`, `POST /v1/admin/jobs/{id}/retry`, `POST /v1/admin/jobs/{id}/cancel`, and `GET /v1/admin/blueprints/{target}`. |
| Modify | `crates/stream-api/src/routes/storage.rs` | Add `POST /v1/storage/profiles/{id}/verify-playback` testing CORS preflight + `Range` byte read + exposed headers (`Content-Range`, `Accept-Ranges`, `ETag`) and returning exact fix JSON/hint on failure. |
| Create/Modify | `crates/stream-worker/src/dispatch.rs` & `crates/stream-api/src/routes/uploads.rs` | Durable non-blocking dispatch bridge invoking configured `ComputeExecutor` (`EmbeddedWorkerExecutor`, `KubernetesJobExecutor`, `EcsTaskExecutor`, `ExternalWebhookExecutor`) from `RuntimePolicy`. |
| Modify | `crates/stream-server/src/lib.rs` | Bind optional secondary admin HTTP listener (`[security].admin_listen_addr`) serving *only* `/admin`, `/v1/admin/*`, `/v1/storage/*`, `/v1/audit/*`, `/healthz*`, and `/metrics`, while optionally disabling admin routes on the public listener. |

---

## Bite-Sized Implementation Tasks

### Task 1: Admin Overview Telemetry & Job Control Endpoints
* **Interfaces:**
  * `MetadataStore::get_admin_overview(&self, now: DateTime<Utc>) -> CoreResult<AdminOverviewSnapshot>`
  * `GET /v1/admin/overview`, `GET /v1/admin/jobs?status=&limit=`, `POST /v1/admin/jobs/{id}/retry`, `POST /v1/admin/jobs/{id}/cancel`
* **Steps:**
  1. Write failing SQLite + Postgres + API tests asserting accurate queue counts (`queued`, `running`, `failed`, `completed`), oldest queued job age, expired upload backlog, staging pressure status, cost hints (flagging active profiles with `delete_raw_after_ready == false` or `redirect_segments_to_public_url == false`), and `409 Conflict` when retrying an actively `running` job.
  2. Implement SQL aggregation queries in `stream-metadata` and HTTP handlers in `crates/stream-api/src/routes/admin_ops.rs` (gated by `require_admin_access` + audit logged).
  3. Verify all tests pass.

### Task 2: Storage Playback & CORS Verification Probe
* **Interfaces:**
  * `POST /v1/storage/profiles/{id}/verify-playback` (body `{ origin?: String }`) -> `PlaybackProbeReport { ok: bool, delivery_mode: String, presign_ok: bool, range_status: Option<u16>, cors_allow_origin: Option<String>, cors_expose_headers: Option<String>, remediation: Option<String>, suggested_cors_json: Option<serde_json::Value> }`
* **Steps:**
  1. Write failing tests against mock S3/R2 HTTP server: (a) missing `Access-Control-Allow-Origin` -> returns `ok: false` + `suggested_cors_json`; (b) missing `Content-Range` in `Access-Control-Expose-Headers` -> warns clearly; (c) full `206 Partial Content` + CORS headers -> `ok: true`.
  2. Implement probe in `crates/stream-api/src/routes/storage.rs` using SSRF-safe HTTP client (putting a tiny 64-byte probe object or existing header test, checking `OPTIONS` + `GET` with `Origin` + `Range: bytes=0-15`, cleaning up immediately).
  3. Verify tests pass.

### Task 3: Outbox-Safe `ComputeExecutor` Push Dispatch Bridge
* **Interfaces:**
  * Consumes: `ComputeExecutor` trait (`crates/stream-worker/src/compute.rs`), `RuntimePolicyCache`
  * Produces: `ComputeDispatchBridge::notify_job_enqueued(&self, req: ComputeDispatchRequest)`
* **Steps:**
  1. Write failing tests verifying: (a) `external_webhook` dispatch fires signed `ComputeDispatchRequest` with `job_id` & `video_id` after `enqueue`; (b) unreachable/500 webhook endpoint does NOT fail `complete_upload` and increments dispatch failure metric + diagnostic log.
  2. Wire `ComputeDispatchBridge` into `uploads.rs` (`complete_upload` & `create_video` remote URL) spawned via bounded async task / outbox worker.
  3. Verify tests pass.

### Task 4: Optional Dedicated Admin Network Listener (`admin_listen_addr`)
* **Interfaces:**
  * `SecurityConfig::admin_listen_addr: Option<String>` + `SecurityConfig::public_expose_admin: bool` (default `true` for simple single-port, settable to `false` when isolating `:9090` to VPC/VPN)
* **Steps:**
  1. Write failing validation test (`admin_listen_addr` colliding with public address rejected) and dual-listener integration test verifying public port `:0` returns `404`/`403` on `/admin` & `/v1/admin/*` when `public_expose_admin = false` while admin port `:0` serves them with full bootstrap auth.
  2. Update `stream-api/src/routes/mod.rs` (`admin_only_router` vs `public_router`) and `stream-server/src/lib.rs` to bind both listeners cleanly with graceful shutdown.
  3. Verify tests pass.

### Task 5: Dynamic Setup Blueprint Generator (`GET /v1/admin/blueprints/{target}`)
* **Interfaces:**
  * Targets: `env`, `docker-compose`, `k8s-scaledjob`, `ecs-fargate`, `systemd`
  * Accepts query `?db=postgres|sqlite&topology=split|all&worker_image=...&api_image=...`
* **Steps:**
  1. Write failing tests verifying generated manifests contain **zero secrets**, match active storage profile IDs / media settings, use `--mode api` for control-plane & `--mode worker-once --claim-next` (or `--mode worker`) for workers, and parse as valid YAML/JSON.
  2. Implement clean template builders in `crates/stream-api/src/routes/admin_ops.rs` (`build_blueprint(...)`).
  3. Verify tests pass.

---

## Testing & Verification Plan
* **Unit & Integration:** Overview SQL counts on both SQLite & Postgres; CORS probe simulation (`206` pass vs missing `Access-Control-Allow-Origin` fail); dual-port shutdown drain; non-blocking dispatch on dead webhook.
* **Security:** Verify `public_expose_admin = false` truly strips admin routes from public router; verify blueprints never leak `STREAM_MASTER_KEY` or S3 keys; verify SSRF rejection on webhook/K8s endpoints inside `DispatchPolicy`.

## Senior Audit & Review Checklist
- [ ] Upload completion remains fast & reliable even when external compute dispatch webhooks time out.
- [ ] Playback CORS probe reproduces the exact browser `Origin` + `Range` flow cleanly and deletes probe objects in all paths.
- [ ] All overview endpoints bounded and indexed (no full-table scan on large datasets).
- [ ] `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, and workspace tests pass cleanly.
