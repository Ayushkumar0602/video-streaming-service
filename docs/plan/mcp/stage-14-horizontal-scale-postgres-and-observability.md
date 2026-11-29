# Stage 14: Horizontal Scale Persistence (Postgres + NATS/SQS), Prometheus Metrics & K8s Probes

> **Goal:** Remove the single-writer SQLite ceiling so `stream-api` and `stream-worker` scale horizontally to 10+ stateless pods across availability zones, expose production Prometheus/OpenTelemetry observability, and split Kubernetes liveness vs readiness probes cleanly.

**Addresses Audit Flaws:** SQLite single-writer lock across multi-pod API + Worker deployments, volatile in-memory `RingDiagnosticsLogStore` lost on restart, single `/healthz` mixing process liveness with storage/DB readiness.

---

## 1. Architecture & SOLID Design (Zero Rewrite via Stage 1 DIP)

Because every business workflow already depends strictly on traits in `stream-core` (`MetadataStore`, `JobQueue`, `StorageBackend`, `DiagnosticsLogStore`), **zero domain or handler logic changes** when plugging in horizontal adapters:

```
                         ┌──────────────────────────────────┐
  stateless stream-api   │        PostgreSQL 16+            │
  (N pods behind ALB) ───┼──► MetadataStore (PgPool + Tx)   │
                         │    Idempotency + Webhook Outbox  │
  stateless stream-worker│    JobQueue (FOR UPDATE SKIP     │
  (K8s / Karpenter GPU) ─┼──► LOCKED + LISTEN/NOTIFY)       │
                         └──────────────────────────────────┘
                                         │
                                    /metrics + OTel
                                         ▼
                              Prometheus / Grafana / Alerts
```

---

## 2. Detailed Implementation Tasks & Edge Cases

### Task 1: `PostgresMetadataStore` & `PostgresJobQueue` (`crates/stream-metadata`, `crates/stream-queue`)
- **Files:** `Cargo.toml` (`sqlx` add `"postgres"` feature behind feature flag or workspace), `crates/stream-metadata/src/{lib.rs,postgres.rs}`, `crates/stream-metadata/migrations_pg/`, `crates/stream-queue/src/{lib.rs,postgres.rs}`
- **Changes:**
  1. Keep `SqliteMetadataStore` & `SqliteJobQueue` 100% functional as zero-dependency default (`sqlite://...`) for local dev & single-node EC2!
  2. Dispatch backend cleanly at startup from URL scheme (`sqlite://...` vs `postgres://...` / `postgresql://...`) behind `Arc<dyn MetadataStore>` and `Arc<dyn JobQueue>`.
  3. **`PostgresJobQueue` High-Concurrency Claiming (`FOR UPDATE SKIP LOCKED`):**
     - `claim_next` executes a single atomic `UPDATE jobs ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING ...` -> **zero lock contention** across 50+ concurrent workers!
     - Use Postgres `LISTEN job_enqueued` / `NOTIFY job_enqueued` in `enqueue` so idle workers wake up in **< 5ms** without 500ms polling loops (retaining a 10s fallback tick solely for lease-expiry reclamation!).
  4. **Pool Sizing & Timeouts:** Configure `acquire_timeout`, `max_connections` (`config.database.max_connections`), and statement timeouts cleanly so slow queries never cascade-hang HTTP handlers.

### Task 2: `MetricsRecorder` Port, `/metrics` Prometheus Endpoint & OTel Tracing (`stream-core`, `stream-api`, `stream-worker`, `stream-server`)
- **Files:** `crates/stream-core/src/ports.rs`, `crates/stream-server/src/metrics.rs`, `crates/stream-api/src/routes/health.rs`
- **DIP Design:**
  - Define lightweight `MetricsRecorder` trait (or `metrics` facade adapter) in `stream-core` (`NoopMetricsRecorder` default for unit tests) tracking:
    - `http_requests_total{route, status}`, `http_request_duration_seconds`
    - `uploads_bytes_total{method}`, `uploads_active_sessions`
    - `transcode_jobs_total{status, encoder}`, `transcode_duration_seconds`, `queue_claim_wait_seconds`
    - `stream_cache_hits_total{cache="manifest|ready_status", result="hit|miss"}`
    - `storage_errors_total{op}`
- Expose `GET /metrics` (protected cleanly by `metrics_auth_token` or internal network bind port when configured) in Prometheus text format.
- Optional OpenTelemetry OTLP export (`--otlp-endpoint` / `STREAM_OBSERVABILITY__OTLP_ENDPOINT`) for distributed trace correlation (`trace_id` across `POST /v1/videos` -> `enqueue` -> `claim_next` -> `ffmpeg` -> `webhook`).

### Task 3: Kubernetes Liveness vs Readiness Probes & Graceful Drain (`stream-api/src/routes/health.rs`, `stream-server/src/lib.rs`)
- **Files:** `crates/stream-api/src/routes/health.rs`, `crates/stream-server/src/lib.rs`
- **Changes:**
  - **`GET /healthz/live`:** Fast in-memory `200 OK` (process is responsive; never triggers pod restart if DB is transiently overloaded).
  - **`GET /healthz/ready`:** Actively pings DB (`SELECT 1` with `1s` timeout) and checks `shutting_down` atomic flag -> returns `503 Service Unavailable` immediately upon `SIGTERM` so Kubernetes / ALB stops routing new requests *before* draining active streams/uploads (`shutdown_grace_secs`).
  - Keep existing `GET /healthz` unchanged for backwards compatibility.

---

## 3. Verification & Success Criteria
- Dual-backend contract test suite (`MetadataStore` & `JobQueue` behavior matrix) runs against SQLite in CI and Postgres (`TEST_POSTGRES_URL` env-gated integration suite) verifying identical state transitions, lease expiry, `FOR UPDATE SKIP LOCKED` zero-duplicate claim under 20 parallel worker tasks, and `LISTEN/NOTIFY` sub-50ms wakeup.
- `/healthz/ready` returns `503` immediately after `shutdown` signal triggers and returns `200` with verified DB ping under normal operation.
- `/metrics` output parses cleanly against Prometheus text exposition format (`# TYPE ... counter|histogram`).
