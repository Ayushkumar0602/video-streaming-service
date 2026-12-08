//! Durable PostgreSQL-backed [`JobQueue`] implementation using `FOR UPDATE SKIP LOCKED`
//! and `LISTEN`/`NOTIFY` sub-millisecond worker wakeups.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::postgres::{PgListener, PgPoolOptions, PgRow};
use sqlx::{PgConnection, PgPool, Row};
use stream_core::{
    CoreError, CoreResult, DatabaseConfig, ExpiredLeaseSweepReport, HeartbeatOutcome, JobQueue,
    TranscodeJob, VideoStatus,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use stream_metadata::postgres::check_tenant_active_jobs_quota_pg_tx;

use crate::{compute_future_ts, map_sqlx_err, validate_non_empty};

const JOB_ENQUEUED_CHANNEL: &str = "job_enqueued";

struct PgJobSignal {
    wake: Notify,
    pending: AtomicBool,
    cancel: CancellationToken,
}

impl Drop for PgJobSignal {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Persistent PostgreSQL transcode job queue implementing [`JobQueue`].
#[derive(Clone)]
pub struct PostgresJobQueue {
    pool: PgPool,
    signal: Arc<PgJobSignal>,
}

impl std::fmt::Debug for PostgresJobQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresJobQueue")
            .field("pool", &self.pool)
            .finish()
    }
}

impl PostgresJobQueue {
    /// Creates a new [`PostgresJobQueue`] backed by the provided PostgreSQL connection pool
    /// and spawns a background `LISTEN job_enqueued` task that stops cleanly when all clones drop.
    pub fn new(pool: PgPool) -> Self {
        let cancel = CancellationToken::new();
        let signal = Arc::new(PgJobSignal {
            wake: Notify::new(),
            pending: AtomicBool::new(false),
            cancel: cancel.clone(),
        });
        spawn_listener_task(pool.clone(), Arc::clone(&signal), cancel);
        Self { pool, signal }
    }

    /// Connects a dedicated PostgreSQL pool from [`DatabaseConfig`] (useful in standalone tests).
    pub async fn connect(cfg: &DatabaseConfig) -> CoreResult<Self> {
        let statement_timeout_ms = cfg
            .statement_timeout_secs
            .saturating_mul(1000)
            .min(i32::MAX as u64);
        let pool = PgPoolOptions::new()
            .max_connections(cfg.max_connections.max(1))
            .acquire_timeout(Duration::from_secs(cfg.acquire_timeout_secs.max(1)))
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    let sql = format!("SET statement_timeout = {statement_timeout_ms}");
                    sqlx::query(&sql).execute(conn).await.map(|_| ())
                })
            })
            .connect(cfg.url.trim())
            .await
            .map_err(map_sqlx_err)?;
        Ok(Self::new(pool))
    }

    /// Wakes any local waiter immediately (primarily used in tests).
    pub fn notify_local_waiters(&self) {
        self.signal.pending.store(true, Ordering::Release);
        self.signal.wake.notify_waiters();
    }
}

fn spawn_listener_task(pool: PgPool, signal: Arc<PgJobSignal>, cancel: CancellationToken) {
    let weak_signal = Arc::downgrade(&signal);
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            loop {
                if cancel.is_cancelled() {
                    break;
                }
                let mut listener = match PgListener::connect_with(&pool).await {
                    Ok(listener) => listener,
                    Err(err) => {
                        warn!(error = %err, "postgres job listener connect failed; retrying");
                        tokio::select! {
                            _ = cancel.cancelled() => break,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                        }
                    }
                };

                if let Err(err) = listener.listen(JOB_ENQUEUED_CHANNEL).await {
                    warn!(error = %err, "postgres job LISTEN failed; reconnecting");
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                    }
                }

                // Trigger a catch-up poll after subscribing/reconnecting so enqueues emitted
                // while disconnected or during setup are never missed.
                if let Some(sig) = weak_signal.upgrade() {
                    sig.pending.store(true, Ordering::Release);
                    sig.wake.notify_waiters();
                } else {
                    return;
                }

                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        recv = listener.recv() => match recv {
                            Ok(_) => {
                                if let Some(sig) = weak_signal.upgrade() {
                                    sig.pending.store(true, Ordering::Release);
                                    sig.wake.notify_waiters();
                                } else {
                                    return;
                                }
                            }
                            Err(err) => {
                                warn!(error = %err, "postgres job listener stream error; reconnecting");
                                break;
                            }
                        }
                    }
                }
            }
        });
    }
}

impl PostgresJobQueue {
    async fn enqueue_inner(
        &self,
        video_id: &str,
        max_attempts: u32,
        enforce_admission_quota: bool,
    ) -> CoreResult<Option<String>> {
        validate_non_empty(video_id, "video_id")?;
        if max_attempts == 0 {
            return Err(CoreError::Validation(
                "max_attempts must be at least 1".to_string(),
            ));
        }
        let max_attempts_i32 = u32_to_i32(max_attempts, "max_attempts")?;

        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let video_row = sqlx::query(
            "SELECT status, source_key, tenant_id FROM videos WHERE id = $1 FOR UPDATE",
        )
        .bind(video_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("video '{video_id}'")))?;

        let status_raw: String = video_row.try_get("status").map_err(map_sqlx_err)?;
        let status = VideoStatus::from_str(&status_raw)?;
        let tenant_id: Option<String> = video_row.try_get("tenant_id").map_err(map_sqlx_err)?;

        if enforce_admission_quota {
            match status {
                VideoStatus::Deleted | VideoStatus::Deleting => {
                    return Err(CoreError::NotFound(format!("video '{video_id}'")));
                }
                VideoStatus::Ready | VideoStatus::Processing => {
                    tx.commit().await.map_err(map_sqlx_err)?;
                    return Ok(None);
                }
                VideoStatus::Failed => {
                    return Err(CoreError::Conflict(format!(
                        "video '{video_id}' cannot be queued from status 'failed'"
                    )));
                }
                VideoStatus::Queued => {
                    let existing_active: Option<String> = sqlx::query_scalar(
                        "SELECT id FROM jobs WHERE video_id = $1 AND status IN ('pending', 'leased') LIMIT 1",
                    )
                    .bind(video_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(map_sqlx_err)?;
                    if existing_active.is_some() {
                        tx.commit().await.map_err(map_sqlx_err)?;
                        return Ok(None);
                    }
                }
                VideoStatus::Uploading => {}
            }

            let lock_key = tenant_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("*");
            sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1)::bigint)")
                .bind(lock_key)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;

            check_tenant_active_jobs_quota_pg_tx(&mut tx, tenant_id.as_deref()).await?;

            if status == VideoStatus::Uploading {
                sqlx::query(
                    "UPDATE videos
                     SET status = 'queued',
                         progress_pct = 0,
                         updated_at = $1
                     WHERE id = $2 AND status = 'uploading'",
                )
                .bind(Utc::now())
                .bind(video_id)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
            }
        } else if status == VideoStatus::Deleted {
            return Err(CoreError::InvalidState {
                from: VideoStatus::Deleted.as_str().to_string(),
                to: VideoStatus::Queued.as_str().to_string(),
            });
        }

        let video_source_key: Option<String> =
            video_row.try_get("source_key").map_err(map_sqlx_err)?;
        let source_key = match video_source_key.filter(|s| !s.trim().is_empty()) {
            Some(key) => key,
            None => sqlx::query_scalar::<_, String>(
                "SELECT target_key FROM upload_sessions
                 WHERE video_id = $1
                 ORDER BY created_at DESC
                 LIMIT 1",
            )
            .bind(video_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                CoreError::Validation(format!("video '{video_id}' has no source_key"))
            })?,
        };

        let job_id = stream_core::new_id();
        let now = Utc::now();

        sqlx::query(
            "INSERT INTO jobs (
                id, video_id, source_key, status, attempts, max_attempts,
                claimed_by, lease_expires_at, next_run_at, last_error,
                created_at, updated_at
            ) VALUES (
                $1, $2, $3, 'pending', 0, $4,
                NULL, NULL, $5, NULL,
                $5, $5
            )",
        )
        .bind(&job_id)
        .bind(video_id)
        .bind(&source_key)
        .bind(max_attempts_i32)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(JOB_ENQUEUED_CHANNEL)
            .bind(&job_id)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        debug!(job_id = %job_id, video_id = %video_id, max_attempts, "enqueued transcode job (pg)");
        Ok(Some(job_id))
    }
}

#[async_trait]
impl JobQueue for PostgresJobQueue {
    async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String> {
        self.enqueue_inner(video_id, max_attempts, false)
            .await?
            .ok_or_else(|| CoreError::InvalidState {
                from: "ready".into(),
                to: "queued".into(),
            })
    }

    async fn enqueue_admitted_job(
        &self,
        video_id: &str,
        max_attempts: u32,
    ) -> CoreResult<Option<String>> {
        self.enqueue_inner(video_id, max_attempts, true).await
    }

    async fn claim_next(
        &self,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        validate_non_empty(worker_id, "worker_id")?;
        // Clear pending signal before scanning Postgres so notifications arriving during or
        // after an empty query set `pending = true` and are never missed by `wait_until_ready`.
        self.signal.pending.store(false, Ordering::Release);

        let now = Utc::now();
        let lease_expires_at = compute_future_ts(now, lease_secs);

        let updated_row = sqlx::query(
            "WITH candidate AS (
                 SELECT j.id
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE v.status NOT IN ('deleted', 'deleting')
                   AND j.attempts < j.max_attempts
                   AND (
                       (j.status = 'pending' AND j.next_run_at <= $2)
                       OR (j.status = 'leased' AND j.lease_expires_at <= $2)
                   )
                 ORDER BY j.created_at ASC, j.id ASC
                 FOR UPDATE OF j SKIP LOCKED
                 LIMIT 1
             )
             UPDATE jobs
             SET status = 'leased',
                 attempts = attempts + 1,
                 claimed_by = $1,
                 lease_expires_at = $3,
                 updated_at = $2
             FROM candidate
             WHERE jobs.id = candidate.id
             RETURNING jobs.id, jobs.video_id, jobs.source_key, jobs.attempts, jobs.max_attempts,
                       jobs.claimed_by, jobs.lease_expires_at, jobs.next_run_at, jobs.last_error,
                       jobs.created_at, jobs.updated_at",
        )
        .bind(worker_id)
        .bind(now)
        .bind(lease_expires_at)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let Some(row) = updated_row else {
            return Ok(None);
        };

        let job = row_to_transcode_job(&row)?;
        debug!(
            job_id = %job.id,
            video_id = %job.video_id,
            worker_id = %worker_id,
            attempts = job.attempts,
            "claimed transcode job (pg)"
        );
        Ok(Some(job))
    }

    async fn claim_job_by_id(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        validate_non_empty(job_id, "job_id")?;
        validate_non_empty(worker_id, "worker_id")?;
        let now = Utc::now();
        let lease_expires_at = compute_future_ts(now, lease_secs);

        let updated_row = sqlx::query(
            "UPDATE jobs
             SET status = 'leased',
                 attempts = attempts + 1,
                 claimed_by = $1,
                 lease_expires_at = $3,
                 updated_at = $2
             WHERE id = $4
               AND attempts < max_attempts
               AND EXISTS (
                   SELECT 1 FROM videos v WHERE v.id = jobs.video_id AND v.status NOT IN ('deleted', 'deleting')
               )
               AND (
                   (status = 'pending' AND next_run_at <= $2)
                   OR (status = 'leased' AND lease_expires_at <= $2)
               )
             RETURNING id, video_id, source_key, attempts, max_attempts,
                       claimed_by, lease_expires_at, next_run_at, last_error,
                       created_at, updated_at",
        )
        .bind(worker_id)
        .bind(now)
        .bind(lease_expires_at)
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        updated_row.as_ref().map(row_to_transcode_job).transpose()
    }

    async fn heartbeat(&self, job_id: &str, worker_id: &str, lease_secs: i64) -> CoreResult<()> {
        self.heartbeat_checked(job_id, worker_id, lease_secs)
            .await
            .map(|_| ())
    }

    async fn heartbeat_checked(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<HeartbeatOutcome> {
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let now = Utc::now();
        let lease_expires_at = compute_future_ts(now, lease_secs);

        let result = sqlx::query(
            "UPDATE jobs
             SET lease_expires_at = $1,
                 updated_at = $2
             WHERE id = $3 AND status = 'leased' AND claimed_by = $4",
        )
        .bind(lease_expires_at)
        .bind(now)
        .bind(job_id)
        .bind(worker_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let outcome = if result.rows_affected() == 1 {
            let video_status: Option<String> = sqlx::query_scalar(
                "SELECT v.status
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE j.id = $1",
            )
            .bind(job_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

            if matches!(video_status.as_deref(), Some("deleted" | "deleting")) {
                HeartbeatOutcome::CancelRequested
            } else {
                HeartbeatOutcome::Continue
            }
        } else {
            return Err(classify_lease_mismatch(&mut tx, job_id, worker_id, "heartbeat").await);
        };

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(outcome)
    }

    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let now = Utc::now();

        let result = sqlx::query(
            "UPDATE jobs
             SET status = 'completed',
                 lease_expires_at = NULL,
                 updated_at = $1
             WHERE id = $2 AND status = 'leased' AND claimed_by = $3",
        )
        .bind(now)
        .bind(job_id)
        .bind(worker_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if result.rows_affected() == 1 {
            tx.commit().await.map_err(map_sqlx_err)?;
            debug!(job_id = %job_id, worker_id = %worker_id, "completed transcode job (pg)");
            Ok(())
        } else {
            Err(classify_lease_mismatch(&mut tx, job_id, worker_id, "complete").await)
        }
    }

    async fn fail(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
    ) -> CoreResult<()> {
        self.fail_with_options(job_id, worker_id, error, retry_after_secs, true)
            .await
    }

    async fn fail_with_options(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
    ) -> CoreResult<()> {
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let row = sqlx::query(
            "SELECT status, claimed_by, attempts, max_attempts FROM jobs WHERE id = $1 FOR UPDATE",
        )
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("job '{job_id}'")))?;

        let status: String = row.try_get("status").map_err(map_sqlx_err)?;
        let claimed_by: Option<String> = row.try_get("claimed_by").map_err(map_sqlx_err)?;
        if status != "leased" || claimed_by.as_deref() != Some(worker_id) {
            return Err(CoreError::Conflict(format!(
                "job '{job_id}' cannot be failed by '{worker_id}' (status={status}, claimed_by={claimed_by:?})"
            )));
        }

        let attempts: i32 = row.try_get("attempts").map_err(map_sqlx_err)?;
        let max_attempts: i32 = row.try_get("max_attempts").map_err(map_sqlx_err)?;

        let now = Utc::now();
        let (next_status, next_run_at) = if retryable && attempts < max_attempts {
            ("pending", compute_future_ts(now, retry_after_secs))
        } else {
            ("dead", now)
        };

        sqlx::query(
            "UPDATE jobs
             SET status = $1,
                 last_error = $2,
                 claimed_by = NULL,
                 lease_expires_at = NULL,
                 next_run_at = $3,
                 updated_at = $4
             WHERE id = $5 AND status = 'leased' AND claimed_by = $6",
        )
        .bind(next_status)
        .bind(error)
        .bind(next_run_at)
        .bind(now)
        .bind(job_id)
        .bind(worker_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        debug!(
            job_id = %job_id,
            worker_id = %worker_id,
            next_status,
            attempts,
            max_attempts,
            "recorded transcode job failure (pg)"
        );
        Ok(())
    }

    async fn release_lease(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.release_lease_with_delay(job_id, worker_id, Duration::ZERO)
            .await
    }

    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: Duration,
    ) -> CoreResult<()> {
        self.release_lease_with_delay(job_id, worker_id, delay)
            .await
    }

    async fn wait_until_ready(&self, max_wait: Duration) {
        let notified = self.signal.wake.notified();
        tokio::pin!(notified);
        if self.signal.pending.swap(false, Ordering::AcqRel) {
            return;
        }
        let _ = tokio::time::timeout(max_wait, notified).await;
        self.signal.pending.store(false, Ordering::Release);
    }

    async fn reclaim_or_deadletter_expired_leases(
        &self,
        now: DateTime<Utc>,
        retry_after_secs: i64,
    ) -> CoreResult<ExpiredLeaseSweepReport> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let expired_rows = sqlx::query(
            "SELECT j.id, j.video_id, j.attempts, j.max_attempts, j.claimed_by, v.status AS video_status
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE j.status = 'leased'
               AND j.lease_expires_at IS NOT NULL
               AND j.lease_expires_at <= $1
             ORDER BY j.lease_expires_at ASC, j.id ASC
             LIMIT 100
             FOR UPDATE OF j SKIP LOCKED",
        )
        .bind(now)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let mut report = ExpiredLeaseSweepReport::default();
        if expired_rows.is_empty() {
            tx.commit().await.map_err(map_sqlx_err)?;
            return Ok(report);
        }

        let next_run_at = compute_future_ts(now, retry_after_secs.max(0));
        for row in expired_rows {
            let job_id: String = row.try_get("id").map_err(map_sqlx_err)?;
            let video_id: String = row.try_get("video_id").map_err(map_sqlx_err)?;
            let attempts: i32 = row.try_get("attempts").map_err(map_sqlx_err)?;
            let max_attempts: i32 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
            let claimed_by: Option<String> = row.try_get("claimed_by").map_err(map_sqlx_err)?;
            let video_status: String = row.try_get("video_status").map_err(map_sqlx_err)?;
            let worker_label = claimed_by.as_deref().unwrap_or("unknown");

            if matches!(
                video_status.as_str(),
                "deleted" | "deleting" | "ready" | "failed"
            ) {
                let terminal_job_status = match video_status.as_str() {
                    "ready" => "completed",
                    "failed" => "dead",
                    _ => "cancelled",
                };
                sqlx::query(
                    "UPDATE jobs
                     SET status = $1,
                         claimed_by = NULL,
                         lease_expires_at = NULL,
                         updated_at = $2
                     WHERE id = $3 AND status = 'leased'",
                )
                .bind(terminal_job_status)
                .bind(now)
                .bind(&job_id)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
                continue;
            }

            if attempts < max_attempts {
                let requeue_msg = format!(
                    "worker '{worker_label}' lease expired (attempt {attempts}/{max_attempts}); re-queued"
                );
                let updated = sqlx::query(
                    "UPDATE jobs
                     SET status = 'pending',
                         claimed_by = NULL,
                         lease_expires_at = NULL,
                         next_run_at = $1,
                         last_error = COALESCE(NULLIF(last_error, ''), $2),
                         updated_at = $3
                     WHERE id = $4 AND status = 'leased'",
                )
                .bind(next_run_at)
                .bind(&requeue_msg)
                .bind(now)
                .bind(&job_id)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;

                if updated.rows_affected() == 1 {
                    sqlx::query(
                        "UPDATE videos
                         SET status = 'queued',
                             stage_detail = 'worker lease expired; re-queued',
                             updated_at = $1
                         WHERE id = $2 AND status IN ('processing', 'uploading')",
                    )
                    .bind(now)
                    .bind(&video_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_sqlx_err)?;

                    sqlx::query("SELECT pg_notify($1, $2)")
                        .bind(JOB_ENQUEUED_CHANNEL)
                        .bind(&job_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(map_sqlx_err)?;

                    report.requeued.push((job_id, video_id));
                }
            } else {
                let dead_msg = format!(
                    "worker '{worker_label}' lease expired after {attempts}/{max_attempts} attempts (possible OOM/SIGKILL)"
                );
                let updated = sqlx::query(
                    "UPDATE jobs
                     SET status = 'dead',
                         claimed_by = NULL,
                         lease_expires_at = NULL,
                         last_error = $1,
                         updated_at = $2
                     WHERE id = $3 AND status = 'leased'",
                )
                .bind(&dead_msg)
                .bind(now)
                .bind(&job_id)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;

                if updated.rows_affected() == 1 {
                    let vid_updated = sqlx::query(
                        "UPDATE videos
                         SET status = 'failed',
                             error_message = $1,
                             stage_detail = 'dead_letter_lease_expired',
                             updated_at = $2
                         WHERE id = $3 AND status NOT IN ('deleted', 'deleting', 'ready', 'failed')",
                    )
                    .bind(&dead_msg)
                    .bind(now)
                    .bind(&video_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_sqlx_err)?;

                    if vid_updated.rows_affected() == 1 {
                        report.dead_lettered.push((job_id, video_id, dead_msg));
                    }
                }
            }
        }

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(report)
    }
}

impl PostgresJobQueue {
    async fn release_lease_with_delay(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: Duration,
    ) -> CoreResult<()> {
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let now = Utc::now();
        let next_run_at = if delay.is_zero() {
            now
        } else {
            let delay_ms = i64::try_from(delay.as_millis()).unwrap_or(60_000);
            now + chrono::Duration::milliseconds(delay_ms)
        };
        let updated = sqlx::query(
            "UPDATE jobs
             SET status = 'pending',
                 attempts = GREATEST(0, attempts - 1),
                 claimed_by = NULL,
                 lease_expires_at = NULL,
                 next_run_at = $1,
                 updated_at = $2
             WHERE id = $3 AND status = 'leased' AND claimed_by = $4",
        )
        .bind(next_run_at)
        .bind(now)
        .bind(job_id)
        .bind(worker_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if updated.rows_affected() == 0 {
            return Err(CoreError::Conflict(format!(
                "job '{job_id}' cannot release lease for worker '{worker_id}'"
            )));
        }
        if delay.is_zero() {
            sqlx::query("SELECT pg_notify($1, $2)")
                .bind(JOB_ENQUEUED_CHANNEL)
                .bind(job_id)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }
}

async fn classify_lease_mismatch(
    conn: &mut PgConnection,
    job_id: &str,
    worker_id: &str,
    action: &str,
) -> CoreError {
    match sqlx::query("SELECT status, claimed_by FROM jobs WHERE id = $1")
        .bind(job_id)
        .fetch_optional(conn)
        .await
    {
        Ok(Some(row)) => {
            let status: String = row.try_get("status").unwrap_or_default();
            let claimed_by: Option<String> = row.try_get("claimed_by").unwrap_or(None);
            CoreError::Conflict(format!(
                "job '{job_id}' cannot be {action} by '{worker_id}' (status={status}, claimed_by={claimed_by:?})"
            ))
        }
        Ok(None) => CoreError::NotFound(format!("job '{job_id}'")),
        Err(err) => map_sqlx_err(err),
    }
}

fn u32_to_i32(value: u32, field: &str) -> CoreResult<i32> {
    i32::try_from(value)
        .map_err(|_| CoreError::Validation(format!("{field} value {value} exceeds i32::MAX")))
}

fn i32_to_u32(value: i32, field: &str) -> CoreResult<u32> {
    u32::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u32 in '{field}': {value}")))
}

fn row_to_transcode_job(row: &PgRow) -> CoreResult<TranscodeJob> {
    let attempts_raw: i32 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let max_attempts_raw: i32 = row.try_get("max_attempts").map_err(map_sqlx_err)?;

    Ok(TranscodeJob {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        source_key: row.try_get("source_key").map_err(map_sqlx_err)?,
        attempts: i32_to_u32(attempts_raw, "attempts")?,
        max_attempts: i32_to_u32(max_attempts_raw, "max_attempts")?,
        claimed_by: row.try_get("claimed_by").map_err(map_sqlx_err)?,
        lease_expires_at: row.try_get("lease_expires_at").map_err(map_sqlx_err)?,
        next_run_at: row.try_get("next_run_at").map_err(map_sqlx_err)?,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
    })
}
