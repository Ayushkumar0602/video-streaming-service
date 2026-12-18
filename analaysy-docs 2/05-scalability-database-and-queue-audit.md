# 05 — Scalability, Database, Job Queue & Control Bus Audit

Audited across `crates/stream-metadata/src/*`, all 35 SQL migrations (21 SQLite + 14 PostgreSQL), and `crates/stream-queue/src/*` at commit `fbd28b7`.

## 1. Database Scalability & Query Plan Bottlenecks

### P0 — Full-Table Scan + 2 Correlated Subqueries on Every Quota Write (`ensure_tenant_counter_*`)
- **Locations:** `crates/stream-metadata/src/postgres.rs:4488-4529`, `crates/stream-metadata/src/lib.rs:4695-4733` (called by `adjust_tenant_storage_*` at `postgres.rs:4549`, `lib.rs:4760`).
- **Root Cause:** Executes `INSERT INTO tenant_usage_counters ... SELECT ... FROM videos v WHERE COALESCE(NULLIF(BTRIM(v.tenant_id), ''), '*') = $1 ... ON CONFLICT (tenant_id) DO NOTHING` on *every* upload chunk commit (`postgres.rs:206`), video creation, rendition save, deletion, and **twice** in `finalize_leased_video_artifacts_once` (`postgres.rs:3308, 3373`).
  - SQL evaluates the full `SELECT` **before** checking `ON CONFLICT DO NOTHING` even when the counter row already exists (99.99%+ of calls).
  - `COALESCE(NULLIF(BTRIM(v.tenant_id), ''), '*') = $1` is non-sargable, defeating `idx_videos_tenant_created_at` and forcing a full `videos` scan.
  - Each video row runs **two correlated subqueries** (`upload_sessions` + `renditions`), collapsing write throughput at $10^5$+ videos.
- **Remediation:** Run a fast-path `SELECT 1 FROM tenant_usage_counters WHERE tenant_id = $1` first; execute the backfill only on a cold-start miss using a sargable `WHERE` (`($1 = '*' AND v.tenant_id IS NULL) OR v.tenant_id = $1`) with CTE/JOIN aggregation.

### P0 — Global Stop-the-World Lock in `reconcile_tenant_usage_counters_once`
- **Locations:** `crates/stream-metadata/src/postgres.rs:3220-3272`, `crates/stream-metadata/src/lib.rs:4432-4494`.
- **Root Cause:** `SELECT tenant_id FROM tenant_usage_counters ORDER BY tenant_id FOR UPDATE` (`postgres.rs:3222-3227`) exclusively locks **every tenant row cluster-wide** in one transaction, zeroes all counters, and runs a full-table `videos` scan with 2 correlated subqueries per video. Every concurrent upload, completion, and delete across all tenants stalls or hits `statement_timeout`.
- **Remediation:** Reconcile **one tenant (or small batch) per transaction** using `WHERE tenant_id = $1 FOR UPDATE` and pre-aggregated CTEs (`DISTINCT ON` for `upload_sessions`, `GROUP BY video_id` for `renditions`).

### P0 — Unbounded `FOR UPDATE OF v` Lock in Expired-Lease Sweeper
- **Location:** `crates/stream-queue/src/postgres.rs:910-926` (`reclaim_or_deadletter_expired_leases_once`).
- **Root Cause:** Locks **all** `videos` rows tied to expired leases (`ORDER BY v.id ASC FOR UPDATE OF v`) with **no `LIMIT` and no `SKIP LOCKED`**, even though the follow-up query (`928-939`) only processes `LIMIT 100 FOR UPDATE OF j SKIP LOCKED`. During a worker outage, this piles up locks across thousands of videos.
- **Remediation:** Bound the video lock query to the 100 candidate expired jobs using `LIMIT 100 FOR UPDATE SKIP LOCKED`.

### P1 — Additional Query Plan & Indexing Bottlenecks
- **Unbounded `DELETE` in `prune_execution_logs` (`postgres.rs:2660-2667`, `lib.rs:3742-3750`):** No `LIMIT`; deleting millions of rows in one statement spikes WAL and hits `statement_timeout`. Batch in chunks of `5000` with `FOR UPDATE SKIP LOCKED`.
- **`count_active_videos_by_storage` (`postgres.rs:1663-1679`):** Non-sargable `LOWER(storage_location) = $1` with no index on `videos(storage_location)`.
- **`claim_next` (`stream-queue/src/postgres.rs:384-397`):** `OR` across `status = 'pending'` and `status = 'leased'` with `ORDER BY created_at, id` forces BitmapOr + Sort on every poll. Split into two `UNION ALL` indexed branches (each `LIMIT 1`) or partial indexes.
- **`find_expired_uploads` (`postgres.rs:988-1018`):** Non-sargable `COALESCE(last_activity_at, updated_at)` defeats `idx_upload_sessions_incomplete`; lacks `SKIP LOCKED`.
- **`list_admin_uploads` (`postgres.rs:2757-2821`):** Correlated `COUNT(*)` subquery on `upload_parts` per row and missing index on `upload_sessions(updated_at DESC, id DESC)`.
- **`list_execution_logs` (`postgres.rs:2635-2645`):** `($1::text IS NULL OR col = $1)` defeats selective index plans; `worker_id` has no index.
- **`get_admin_overview` (`postgres.rs:1681-1866`):** Runs 5 full-table aggregate scans on every Admin UI refresh.
- **`prune_expired_idempotency_keys` (`postgres.rs:1080-1100`):** Subquery lacks `FOR UPDATE SKIP LOCKED`.
- **Index hygiene:** `idx_renditions_video_id` is redundant with `idx_renditions_video_profile (video_id, profile_name)`; nullable `execution_logs` indexes (`video_id`, `job_id`, `upload_id`) should be partial (`WHERE col IS NOT NULL`).

## 2. Distributed Job Queue & Lease Fencing

### P0 — `dispatch_generation` Never Enforced (ABA Fencing Bypass)
- **Locations:** `stream-queue/src/lib.rs:288, 302-313, 431-586, 1050-1058, 1177`, `stream-queue/src/postgres.rs:392-637, 810-813, 1001, 1160-1163, 1372-1381`, `stream-metadata/src/postgres.rs:3329-3333, 3594-3599`.
- **Root Cause:**
  1. `jobs.dispatch_generation` is never selected into `TranscodeJob` and never incremented when `claim_next`/`claim_job_by_id` directly reclaims an expired lease.
  2. `heartbeat_checked`, `complete`, `fail_with_options`, and `release_lease_with_delay` fence **solely** on `status = 'leased' AND claimed_by = $worker_id`. `heartbeat_checked` doesn't even check `lease_expires_at > now`, allowing a stalled worker to resurrect an expired lease before the sweeper runs.
  3. Paths that fence on `(claimed_by, attempts)` (`finalize_leased_video_artifacts_once`, `enqueue_chunk_fanout_once`, `try_complete_chunk_and_enqueue_stitch_once`) are vulnerable to ABA reuse because `retry_admin_job_once` resets `attempts = 0` (`3594`) and `release_lease_with_delay` decrements `attempts - 1` (`1375`). A stable pod ID (`worker-0`) reclaiming a job lands on the same `(claimed_by, attempts)`.
- **Remediation:** Add `dispatch_generation: u32` to `TranscodeJob`, increment it on every lease acquisition/reclaim/release/retry, and require `AND attempts = $attempt AND dispatch_generation = $gen` (plus `AND lease_expires_at > $now` on heartbeats) across all lease mutations.

### P1 — Broken Postgres Transient Error Detection & Queue Bugs
- **`is_pg_transient_core_err` dead code (`stream-queue/src/postgres.rs:28-39`, `stream-metadata/src/postgres.rs:4407-4418`):** Checks `lower.contains("40p01") || lower.contains("40001")`, but `map_sqlx_err` strips SQLSTATE codes and only stores `db_err.message()`. Also misses `57P01`, `55P03`, `08006`/`08003`, `PoolTimedOut`, and `Io`.
- **Lost wakeup in `wait_until_ready` (`stream-queue/src/postgres.rs:693-701`):** `pending.swap(false)` runs *before* `notified.as_mut().enable()`, missing concurrent `notify_waiters()` calls.
- **Advisory lock namespace collision (`stream-queue/src/postgres.rs:222, 1180`):** Both `enqueue_inner_once` and `try_complete_chunk_and_enqueue_stitch_once` use single-arg 32-bit `pg_advisory_xact_lock(hashtext($1)::bigint)` in the same global namespace. Use two-arg `pg_advisory_xact_lock(domain_id, hashtext($1))`.
- **Incomplete sibling cancellation (`stream-queue/src/postgres.rs:655, 1102`, `lib.rs:604, 1266`):** Only cancels `'pending'` siblings, leaving `'leased'` siblings burning CPU/GPU.

## 3. Transaction, Pool & Migration Safety

- **P0 — SQLite `ImmediateTx::commit` Leaks Open Transactions (`stream-metadata/src/lib.rs:5676-5702`, `stream-queue/src/lib.rs:1315-1341`):** Calls `self.conn.take()` *before* `COMMIT`. If `COMMIT` fails, `Drop` sees `None` and returns the connection to `SqlitePool` with an open transaction, poisoning future queries (`cannot start a transaction within a transaction`). Fix by executing `ROLLBACK` on `COMMIT` error before returning `Err`.
- **P1 — Postgres Pool Settings (`stream-metadata/src/postgres.rs:58-75`, `stream-queue/src/postgres.rs:83-100`):** Missing `idle_timeout`, `max_lifetime`, `test_before_acquire(true)`, `SET lock_timeout = '5s'`, and `SET idle_in_transaction_session_timeout = '30s'`.
- **P2 — Migration Parity (35 files):** SQLite `0020_tenant_usage_counters.sql:19-25` omits `ORDER BY u.created_at DESC` before `LIMIT 1` (non-deterministic backfill) and omits `DEFAULT` on `updated_at`; SQLite writes millisecond timestamps in migration vs nanosecond in Rust; `jobs.*` counters are 32-bit `INTEGER` in Postgres vs 64-bit in SQLite.

## 4. Redis Streams Broker (`crates/stream-queue/src/broker.rs`)

- **P0 — Single `read_conn` & `cmd_conn` Mutex Contention (`broker.rs:707-708, 917-952, 1106-1143, 1164-1185`):** `receive_job(max_wait)` holds `read_conn.lock().await` for the entire `XREADGROUP BLOCK <max_wait>` duration, head-of-line blocking every other worker task in the pod. `ack_job` acquires `cmd_conn` twice sequentially (`XACK` then `XDEL`) instead of pipelining; TLS `RootCertStore` is rebuilt on every reconnect (`474-484, 836`).
- **P0 — `tokio::select!` Cancellation Tears Down Sockets & Orphans PEL Entries (`broker.rs:1681-1713, 924-950`):** Local wakeups drop `receive_job` mid-await, closing the TCP/TLS socket and orphaning in-flight entries in the PEL for 300s (`DEFAULT_REDIS_AUTOCLAIM_MIN_IDLE`, `689`). `exec_on` (`924-941`) retries non-idempotent `XADD`/`XREADGROUP` on `attempt == 0` I/O errors.
- **P1 — Scaling Past 50+ Workers:** `try_autoclaim_once` (`1004-1019`) runs `XAUTOCLAIM COUNT 1` every `60s` (1,000 crashed entries = 16.6 hours recovery). `NOGROUP` recovery recreates at `0`, replaying up to 100k historical entries (`967, 1029-1031`). `pending_acks` (`1440`) leaks memory on lease expiry/cancellation. Empty broker reads fall straight through to `durable.claim_next()` (`1555`), hammering Postgres on every poll cycle.
- **Remediation:** Replace the 860-line hand-rolled RESP2 client with a multiplexed/pooled client (`fred` or `redis::aio::ConnectionManager`), use a dedicated background reader task pushing into a bounded `mpsc::channel` (eliminating `select!` socket teardown), batch `XAUTOCLAIM COUNT 50`, and gate DB fallback behind a cooldown/backoff.

## 5. Postgres `LISTEN/NOTIFY` Control Bus (`crates/stream-metadata/src/control_bus.rs`)

- **P0 — `sqlx 0.8` Silent Auto-Reconnect Bypasses Catch-Up (`control_bus.rs:108-147`, `stream-queue/src/postgres.rs:118-165`):** `sqlx 0.8`'s `PgListener` defaults to `eager_reconnect(true)`. On transient disconnects, `listener.recv()` reconnects internally without returning `Err`, so the outer catch-up loop (`118-126`) never runs!
- **P0 — Reconnect Catch-Up Omits Security-Critical Events (`control_bus.rs:118-126`):** Even when catch-up runs, it only emits `RuntimePolicyChanged`, `StorageProfileChanged`, and `AuthPolicyChanged`—never `ApiKeyRevoked`, `VideoInvalidated`, or `VideoCancelled`. Pods recovering from a DB blip honor revoked API keys and keep transcoding cancelled videos.
- **P1 — Unchecked 8,000-Byte Payload Limit & PgBouncer Mode (`control_bus.rs:97, 174-187`):** No length guard before `SELECT pg_notify($1, $2)` (Postgres errors `> 8000` bytes); `broadcast::channel(512)` lag must trigger full cache flush; `LISTEN/NOTIFY` requires session-mode pooling (document dedicated non-PgBouncer DSN for listener pool).
- **Remediation:** Use `listener.try_recv().await` (where `Ok(None)` explicitly signals reconnect), emit a wildcard `ClusterEvent::ControlBusResynced` to flush all caches (including revoked API keys and cancellation sets) on reconnect and `RecvError::Lagged`, and enforce `payload.len() <= 7900`.
