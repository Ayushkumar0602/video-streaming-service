//! Durable SQLite and PostgreSQL [`JobQueue`] implementations with timed worker leases and crash recovery.

pub mod broker;
pub mod postgres;

use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
pub use broker::{BrokerBackedJobQueue, BrokerJobMessage, QueueBrokerTransport};
use chrono::{DateTime, Duration, SecondsFormat, Utc};
pub use postgres::PostgresJobQueue;
use sqlx::pool::PoolConnection;
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, Sqlite, SqliteConnection, SqlitePool};
use stream_core::{
    CoreError, CoreResult, ExpiredLeaseSweepReport, HeartbeatOutcome, JobQueue, QueueBackendKind,
    QueueConfig, TranscodeJob, VideoStatus,
};
use stream_metadata::{check_tenant_active_jobs_quota_sqlite_tx, MetadataBackend};
use tracing::debug;

/// Creates the backend-appropriate [`JobQueue`] sharing the pool owned by [`MetadataBackend`].
pub fn connect_job_queue(backend: &MetadataBackend) -> Arc<dyn JobQueue> {
    match backend {
        MetadataBackend::Sqlite(store) => Arc::new(SqliteJobQueue::new(store.pool().clone())),
        MetadataBackend::Postgres(store) => Arc::new(PostgresJobQueue::new(store.pool().clone())),
    }
}

/// Composes the durable SQL [`JobQueue`] with any configured external queue broker (`RedisStreams` or `HttpBridge`).
pub fn connect_job_queue_with_config(
    backend: &MetadataBackend,
    queue_cfg: &QueueConfig,
) -> CoreResult<Arc<dyn JobQueue>> {
    let durable = connect_job_queue(backend);
    match queue_cfg.backend {
        QueueBackendKind::Sql => Ok(durable),
        QueueBackendKind::RedisStreams => {
            #[cfg(feature = "redis-queue")]
            {
                let broker = Arc::new(broker::RedisStreamsBroker::from_config(queue_cfg)?);
                Ok(Arc::new(BrokerBackedJobQueue::new(durable, broker)))
            }
            #[cfg(not(feature = "redis-queue"))]
            {
                let _ = queue_cfg;
                Err(CoreError::Validation(
                    "queue.backend = 'redis_streams' requires the 'redis-queue' feature on stream-queue"
                        .to_string(),
                ))
            }
        }
        QueueBackendKind::HttpBridge => {
            #[cfg(feature = "http-bridge")]
            {
                let broker = Arc::new(broker::HttpQueueBridgeBroker::from_config(queue_cfg)?);
                Ok(Arc::new(BrokerBackedJobQueue::new(durable, broker)))
            }
            #[cfg(not(feature = "http-bridge"))]
            {
                let _ = queue_cfg;
                Err(CoreError::Validation(
                    "queue.backend = 'http_bridge' requires the 'http-bridge' feature on stream-queue"
                        .to_string(),
                ))
            }
        }
    }
}

/// Persistent SQLite transcode job queue implementing [`JobQueue`].
#[derive(Debug, Clone)]
pub struct SqliteJobQueue {
    pool: SqlitePool,
}

impl SqliteJobQueue {
    /// Creates a new [`SqliteJobQueue`] backed by the provided SQLite connection pool.
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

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

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let video_row =
                sqlx::query("SELECT status, source_key, tenant_id FROM videos WHERE id = ?1")
                    .bind(video_id)
                    .fetch_optional(tx.conn())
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
                        return Ok(None);
                    }
                    VideoStatus::Failed => {
                        return Err(CoreError::Conflict(format!(
                            "video '{video_id}' cannot be queued from status 'failed'"
                        )));
                    }
                    VideoStatus::Queued => {
                        let existing_active: Option<String> = sqlx::query_scalar(
                            "SELECT id FROM jobs WHERE video_id = ?1 AND status IN ('pending', 'leased') LIMIT 1",
                        )
                        .bind(video_id)
                        .fetch_optional(tx.conn())
                        .await
                        .map_err(map_sqlx_err)?;
                        if existing_active.is_some() {
                            return Ok(None);
                        }
                    }
                    VideoStatus::Uploading => {}
                }

                check_tenant_active_jobs_quota_sqlite_tx(tx.conn(), tenant_id.as_deref()).await?;

                if status == VideoStatus::Uploading {
                    let now_ts = to_sqlite_ts(Utc::now());
                    sqlx::query(
                        "UPDATE videos
                         SET status = 'queued',
                             progress_pct = 0,
                             updated_at = ?1
                         WHERE id = ?2 AND status = 'uploading'",
                    )
                    .bind(&now_ts)
                    .bind(video_id)
                    .execute(tx.conn())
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
                     WHERE video_id = ?1
                     ORDER BY created_at DESC
                     LIMIT 1",
                )
                .bind(video_id)
                .fetch_optional(tx.conn())
                .await
                .map_err(map_sqlx_err)?
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(format!("video '{video_id}' has no source_key"))
                })?,
            };

            let job_id = stream_core::new_id();
            let now_ts = to_sqlite_ts(Utc::now());

            sqlx::query(
                "INSERT INTO jobs (
                    id, video_id, source_key, status, attempts, max_attempts,
                    claimed_by, lease_expires_at, next_run_at, last_error,
                    created_at, updated_at
                ) VALUES (
                    ?1, ?2, ?3, 'pending', 0, ?4,
                    NULL, NULL, ?5, NULL,
                    ?5, ?5
                )",
            )
            .bind(&job_id)
            .bind(video_id)
            .bind(&source_key)
            .bind(i64::from(max_attempts))
            .bind(&now_ts)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            debug!(job_id = %job_id, video_id = %video_id, max_attempts, "enqueued transcode job");
            Ok(Some(job_id))
        }
        .await;

        match res {
            Ok(job_id) => {
                tx.commit().await?;
                Ok(job_id)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }
}

#[async_trait]
impl JobQueue for SqliteJobQueue {
    async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String> {
        self.enqueue_inner(video_id, max_attempts, false)
            .await?
            .ok_or_else(|| {
                CoreError::InvalidState {
                    from: "ready".into(),
                    to: "queued".into(),
                }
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

        // Lock-free WAL read check avoids acquiring a SQLite write lock when the queue is idle.
        let probe_ts = to_sqlite_ts(Utc::now());
        let has_claimable: Option<i64> = sqlx::query_scalar(
            "SELECT 1
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE v.status NOT IN ('deleted', 'deleting')
               AND j.attempts < j.max_attempts
               AND (
                   (j.status = 'pending' AND j.next_run_at <= ?1)
                   OR (j.status = 'leased' AND j.lease_expires_at <= ?1)
               )
             LIMIT 1",
        )
        .bind(&probe_ts)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        if has_claimable.is_none() {
            return Ok(None);
        }

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let now = Utc::now();
            let now_ts = to_sqlite_ts(now);
            let lease_expires_ts = to_sqlite_ts(compute_future_ts(now, lease_secs));

            let candidate_id: Option<String> = sqlx::query_scalar(
                "SELECT j.id
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE v.status NOT IN ('deleted', 'deleting')
                   AND j.attempts < j.max_attempts
                   AND (
                       (j.status = 'pending' AND j.next_run_at <= ?1)
                       OR (j.status = 'leased' AND j.lease_expires_at <= ?1)
                   )
                 ORDER BY j.created_at ASC, j.id ASC
                 LIMIT 1",
            )
            .bind(&now_ts)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let Some(job_id) = candidate_id else {
                return Ok(None);
            };

            let updated_row = sqlx::query(
                "UPDATE jobs
                 SET status = 'leased',
                     attempts = attempts + 1,
                     claimed_by = ?1,
                     lease_expires_at = ?2,
                     updated_at = ?3
                 WHERE id = ?4
                 RETURNING id, video_id, source_key, attempts, max_attempts,
                           claimed_by, lease_expires_at, next_run_at, last_error,
                           created_at, updated_at",
            )
            .bind(worker_id)
            .bind(&lease_expires_ts)
            .bind(&now_ts)
            .bind(&job_id)
            .fetch_one(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let job = row_to_transcode_job(&updated_row)?;
            debug!(
                job_id = %job.id,
                video_id = %job.video_id,
                worker_id = %worker_id,
                attempts = job.attempts,
                "claimed transcode job"
            );
            Ok(Some(job))
        }
        .await;

        match res {
            Ok(job) => {
                tx.commit().await?;
                Ok(job)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn claim_job_by_id(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        validate_non_empty(job_id, "job_id")?;
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let now = Utc::now();
        let now_ts = to_sqlite_ts(now);
        let lease_expires_ts = to_sqlite_ts(compute_future_ts(now, lease_secs));

        let updated_row = sqlx::query(
            "UPDATE jobs
             SET status = 'leased',
                 attempts = attempts + 1,
                 claimed_by = ?1,
                 lease_expires_at = ?2,
                 updated_at = ?3
             WHERE id = ?4
               AND attempts < max_attempts
               AND EXISTS (
                   SELECT 1 FROM videos v WHERE v.id = jobs.video_id AND v.status NOT IN ('deleted', 'deleting')
               )
               AND (
                   (status = 'pending' AND next_run_at <= ?3)
                   OR (status = 'leased' AND lease_expires_at <= ?3)
               )
             RETURNING id, video_id, source_key, attempts, max_attempts,
                       claimed_by, lease_expires_at, next_run_at, last_error,
                       created_at, updated_at",
        )
        .bind(worker_id)
        .bind(&lease_expires_ts)
        .bind(&now_ts)
        .bind(job_id)
        .fetch_optional(tx.conn())
        .await
        .map_err(map_sqlx_err)?;

        let job = updated_row.as_ref().map(row_to_transcode_job).transpose()?;
        tx.commit().await?;
        Ok(job)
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

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let now = Utc::now();
            let now_ts = to_sqlite_ts(now);
            let lease_expires_ts = to_sqlite_ts(compute_future_ts(now, lease_secs));

            let result = sqlx::query(
                "UPDATE jobs
                 SET lease_expires_at = ?1,
                     updated_at = ?2
                 WHERE id = ?3 AND status = 'leased' AND claimed_by = ?4",
            )
            .bind(&lease_expires_ts)
            .bind(&now_ts)
            .bind(job_id)
            .bind(worker_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if result.rows_affected() == 1 {
                let video_status: Option<String> = sqlx::query_scalar(
                    "SELECT v.status
                     FROM jobs j
                     INNER JOIN videos v ON v.id = j.video_id
                     WHERE j.id = ?1",
                )
                .bind(job_id)
                .fetch_optional(tx.conn())
                .await
                .map_err(map_sqlx_err)?;

                if matches!(video_status.as_deref(), Some("deleted" | "deleting")) {
                    Ok(HeartbeatOutcome::CancelRequested)
                } else {
                    Ok(HeartbeatOutcome::Continue)
                }
            } else {
                Err(classify_lease_mismatch(tx.conn(), job_id, worker_id, "heartbeat").await)
            }
        }
        .await;

        match res {
            Ok(outcome) => {
                tx.commit().await?;
                Ok(outcome)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let now_ts = to_sqlite_ts(Utc::now());

            let result = sqlx::query(
                "UPDATE jobs
                 SET status = 'completed',
                     lease_expires_at = NULL,
                     updated_at = ?1
                 WHERE id = ?2 AND status = 'leased' AND claimed_by = ?3",
            )
            .bind(&now_ts)
            .bind(job_id)
            .bind(worker_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if result.rows_affected() == 1 {
                debug!(job_id = %job_id, worker_id = %worker_id, "completed transcode job");
                Ok(())
            } else {
                Err(classify_lease_mismatch(tx.conn(), job_id, worker_id, "complete").await)
            }
        }
        .await;

        match res {
            Ok(()) => {
                tx.commit().await?;
                Ok(())
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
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

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let row = sqlx::query(
                "SELECT status, claimed_by, attempts, max_attempts FROM jobs WHERE id = ?1",
            )
            .bind(job_id)
            .fetch_optional(tx.conn())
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

            let attempts: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
            let max_attempts: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;

            let now = Utc::now();
            let now_ts = to_sqlite_ts(now);
            let (next_status, next_run_ts) = if retryable && attempts < max_attempts {
                (
                    "pending",
                    to_sqlite_ts(compute_future_ts(now, retry_after_secs)),
                )
            } else {
                ("dead", now_ts.clone())
            };

            sqlx::query(
                "UPDATE jobs
                 SET status = ?1,
                     last_error = ?2,
                     claimed_by = NULL,
                     lease_expires_at = NULL,
                     next_run_at = ?3,
                     updated_at = ?4
                 WHERE id = ?5 AND status = 'leased' AND claimed_by = ?6",
            )
            .bind(next_status)
            .bind(error)
            .bind(&next_run_ts)
            .bind(&now_ts)
            .bind(job_id)
            .bind(worker_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            debug!(
                job_id = %job_id,
                worker_id = %worker_id,
                next_status,
                attempts,
                max_attempts,
                "recorded transcode job failure"
            );
            Ok(())
        }
        .await;

        match res {
            Ok(()) => {
                tx.commit().await?;
                Ok(())
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn release_lease(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.release_lease_with_delay(job_id, worker_id, std::time::Duration::ZERO)
            .await
    }

    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: std::time::Duration,
    ) -> CoreResult<()> {
        self.release_lease_with_delay(job_id, worker_id, delay)
            .await
    }

    async fn reclaim_or_deadletter_expired_leases(
        &self,
        now: DateTime<Utc>,
        retry_after_secs: i64,
    ) -> CoreResult<ExpiredLeaseSweepReport> {
        self.reclaim_or_deadletter_expired_leases_inner(now, retry_after_secs)
            .await
    }
}

impl SqliteJobQueue {
    async fn release_lease_with_delay(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: std::time::Duration,
    ) -> CoreResult<()> {
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let now = Utc::now();
            let now_ts = to_sqlite_ts(now);
            let next_run = if delay.is_zero() {
                now
            } else {
                let delay_ms = i64::try_from(delay.as_millis()).unwrap_or(60_000);
                now + chrono::Duration::milliseconds(delay_ms)
            };
            let next_run_ts = to_sqlite_ts(next_run);
            let updated = sqlx::query(
                "UPDATE jobs
                 SET status = 'pending',
                     attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END,
                     claimed_by = NULL,
                     lease_expires_at = NULL,
                     next_run_at = ?1,
                     updated_at = ?2
                 WHERE id = ?3 AND status = 'leased' AND claimed_by = ?4",
            )
            .bind(&next_run_ts)
            .bind(&now_ts)
            .bind(job_id)
            .bind(worker_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            if updated.rows_affected() == 0 {
                return Err(CoreError::Conflict(format!(
                    "job '{job_id}' cannot release lease for worker '{worker_id}'"
                )));
            }
            Ok(())
        }
        .await;

        match res {
            Ok(()) => {
                tx.commit().await?;
                Ok(())
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn reclaim_or_deadletter_expired_leases_inner(
        &self,
        now: DateTime<Utc>,
        retry_after_secs: i64,
    ) -> CoreResult<ExpiredLeaseSweepReport> {
        let now_ts = to_sqlite_ts(now);
        let has_expired: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM jobs
             WHERE status = 'leased'
               AND lease_expires_at IS NOT NULL
               AND lease_expires_at <= ?1
             LIMIT 1",
        )
        .bind(&now_ts)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        if has_expired.is_none() {
            return Ok(ExpiredLeaseSweepReport::default());
        }

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let expired_rows = sqlx::query(
                "SELECT j.id, j.video_id, j.attempts, j.max_attempts, j.claimed_by, v.status AS video_status
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE j.status = 'leased'
                   AND j.lease_expires_at IS NOT NULL
                   AND j.lease_expires_at <= ?1
                 ORDER BY j.lease_expires_at ASC, j.id ASC
                 LIMIT 100",
            )
            .bind(&now_ts)
            .fetch_all(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let mut report = ExpiredLeaseSweepReport::default();
            let next_run_ts = to_sqlite_ts(compute_future_ts(now, retry_after_secs.max(0)));

            for row in expired_rows {
                let job_id: String = row.try_get("id").map_err(map_sqlx_err)?;
                let video_id: String = row.try_get("video_id").map_err(map_sqlx_err)?;
                let attempts: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
                let max_attempts: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
                let claimed_by: Option<String> = row.try_get("claimed_by").map_err(map_sqlx_err)?;
                let video_status: String = row.try_get("video_status").map_err(map_sqlx_err)?;
                let worker_label = claimed_by.as_deref().unwrap_or("unknown");

                if matches!(video_status.as_str(), "deleted" | "deleting" | "ready" | "failed") {
                    let terminal_job_status = match video_status.as_str() {
                        "ready" => "completed",
                        "failed" => "dead",
                        _ => "cancelled",
                    };
                    sqlx::query(
                        "UPDATE jobs
                         SET status = ?1,
                             claimed_by = NULL,
                             lease_expires_at = NULL,
                             updated_at = ?2
                         WHERE id = ?3 AND status = 'leased'",
                    )
                    .bind(terminal_job_status)
                    .bind(&now_ts)
                    .bind(&job_id)
                    .execute(tx.conn())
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
                             next_run_at = ?1,
                             last_error = COALESCE(NULLIF(last_error, ''), ?2),
                             updated_at = ?3
                         WHERE id = ?4 AND status = 'leased'",
                    )
                    .bind(&next_run_ts)
                    .bind(&requeue_msg)
                    .bind(&now_ts)
                    .bind(&job_id)
                    .execute(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;

                    if updated.rows_affected() == 1 {
                        sqlx::query(
                            "UPDATE videos
                             SET status = 'queued',
                                 stage_detail = 'worker lease expired; re-queued',
                                 updated_at = ?1
                             WHERE id = ?2 AND status IN ('processing', 'uploading')",
                        )
                        .bind(&now_ts)
                        .bind(&video_id)
                        .execute(tx.conn())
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
                             last_error = ?1,
                             updated_at = ?2
                         WHERE id = ?3 AND status = 'leased'",
                    )
                    .bind(&dead_msg)
                    .bind(&now_ts)
                    .bind(&job_id)
                    .execute(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;

                    if updated.rows_affected() == 1 {
                        let vid_updated = sqlx::query(
                            "UPDATE videos
                             SET status = 'failed',
                                 error_message = ?1,
                                 stage_detail = 'dead_letter_lease_expired',
                                 updated_at = ?2
                             WHERE id = ?3 AND status NOT IN ('deleted', 'deleting', 'ready', 'failed')",
                        )
                        .bind(&dead_msg)
                        .bind(&now_ts)
                        .bind(&video_id)
                        .execute(tx.conn())
                        .await
                        .map_err(map_sqlx_err)?;
                        if vid_updated.rows_affected() == 1 {
                            report.dead_lettered.push((job_id, video_id, dead_msg));
                        }
                    }
                }
            }

            Ok(report)
        }
        .await;

        match res {
            Ok(report) => {
                tx.commit().await?;
                Ok(report)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }
}

/// Write-lock-first SQLite transaction that rolls back if dropped before [`Self::commit`].
struct ImmediateTx {
    conn: Option<PoolConnection<Sqlite>>,
}

impl ImmediateTx {
    async fn begin(pool: &SqlitePool) -> CoreResult<Self> {
        let mut conn = pool.acquire().await.map_err(map_sqlx_err)?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;
        Ok(Self { conn: Some(conn) })
    }

    fn conn(&mut self) -> &mut SqliteConnection {
        self.conn.as_mut().expect("transaction already finalized")
    }

    async fn commit(mut self) -> CoreResult<()> {
        let mut conn = self.conn.take().expect("transaction already finalized");
        sqlx::query("COMMIT")
            .execute(&mut *conn)
            .await
            .map(|_| ())
            .map_err(map_sqlx_err)
    }

    async fn rollback(mut self) {
        if let Some(mut conn) = self.conn.take() {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
        }
    }
}

impl Drop for ImmediateTx {
    fn drop(&mut self) {
        if let Some(mut conn) = self.conn.take() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                });
            }
        }
    }
}

async fn classify_lease_mismatch(
    conn: &mut SqliteConnection,
    job_id: &str,
    worker_id: &str,
    action: &str,
) -> CoreError {
    match sqlx::query("SELECT status, claimed_by FROM jobs WHERE id = ?1")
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

pub(crate) fn validate_non_empty(value: &str, field: &str) -> CoreResult<()> {
    if value.trim().is_empty() {
        return Err(CoreError::Validation(format!("{field} must not be empty")));
    }
    Ok(())
}

pub(crate) fn compute_future_ts(now: DateTime<Utc>, secs: i64) -> DateTime<Utc> {
    if secs <= 0 {
        now
    } else {
        now + Duration::seconds(secs)
    }
}

fn to_sqlite_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn from_sqlite_ts(raw: &str, field: &str) -> CoreResult<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| CoreError::Database(format!("invalid timestamp in '{field}': {err}")))
}

fn i64_to_u32(value: i64, field: &str) -> CoreResult<u32> {
    u32::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u32 in '{field}': {value}")))
}

pub(crate) fn map_sqlx_err(err: sqlx::Error) -> CoreError {
    match err {
        sqlx::Error::RowNotFound => CoreError::NotFound("record not found".to_string()),
        sqlx::Error::Database(db_err) => {
            if db_err.is_unique_violation() {
                CoreError::Conflict(db_err.message().to_string())
            } else {
                CoreError::Database(db_err.message().to_string())
            }
        }
        other => CoreError::Database(other.to_string()),
    }
}

fn row_to_transcode_job(row: &SqliteRow) -> CoreResult<TranscodeJob> {
    let attempts_raw: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let max_attempts_raw: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
    let lease_expires_at_raw: Option<String> =
        row.try_get("lease_expires_at").map_err(map_sqlx_err)?;
    let next_run_at_raw: String = row.try_get("next_run_at").map_err(map_sqlx_err)?;
    let created_at_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_at_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;

    Ok(TranscodeJob {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        source_key: row.try_get("source_key").map_err(map_sqlx_err)?,
        attempts: i64_to_u32(attempts_raw, "attempts")?,
        max_attempts: i64_to_u32(max_attempts_raw, "max_attempts")?,
        claimed_by: row.try_get("claimed_by").map_err(map_sqlx_err)?,
        lease_expires_at: lease_expires_at_raw
            .as_deref()
            .map(|raw| from_sqlite_ts(raw, "lease_expires_at"))
            .transpose()?,
        next_run_at: from_sqlite_ts(&next_run_at_raw, "next_run_at")?,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        created_at: from_sqlite_ts(&created_at_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_at_raw, "updated_at")?,
    })
}
