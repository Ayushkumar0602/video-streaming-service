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
    ChunkFanoutItem, CompletedChunkOutputs, CoreError, CoreResult, DistributedChunkMeta,
    ExpiredLeaseSweepReport, HeartbeatOutcome, JobQueue, QueueBackendKind, QueueConfig,
    TranscodeJob, VideoStatus,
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
                     dispatch_generation = dispatch_generation + 1,
                     claimed_by = ?1,
                     lease_expires_at = ?2,
                     updated_at = ?3
                 WHERE id = ?4
                 RETURNING id, video_id, source_key, attempts, max_attempts,
                           dispatch_generation, claimed_by, lease_expires_at, next_run_at, last_error,
                           parent_job_id, job_kind, chunk_index, chunk_meta_json,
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
                 dispatch_generation = dispatch_generation + 1,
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
                       dispatch_generation, claimed_by, lease_expires_at, next_run_at, last_error,
                       parent_job_id, job_kind, chunk_index, chunk_meta_json,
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

    async fn get_job(&self, job_id: &str) -> CoreResult<Option<TranscodeJob>> {
        validate_non_empty(job_id, "job_id")?;
        let row = sqlx::query(
            "SELECT id, video_id, source_key, attempts, max_attempts, dispatch_generation,
                    claimed_by, lease_expires_at, next_run_at, last_error,
                    parent_job_id, job_kind, chunk_index, chunk_meta_json,
                    created_at, updated_at
             FROM jobs WHERE id = ?1 LIMIT 1",
        )
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        row.as_ref().map(row_to_transcode_job).transpose()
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
        self.heartbeat_checked_inner(job_id, worker_id, lease_secs, None, None)
            .await
    }

    async fn heartbeat_checked_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<HeartbeatOutcome> {
        self.heartbeat_checked_inner(
            job_id,
            worker_id,
            lease_secs,
            expected_attempt,
            expected_dispatch_generation,
        )
        .await
    }

    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.complete_inner(job_id, worker_id, None, None).await
    }

    async fn complete_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.complete_inner(
            job_id,
            worker_id,
            expected_attempt,
            expected_dispatch_generation,
        )
        .await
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
        self.fail_with_options_inner(job_id, worker_id, error, retry_after_secs, retryable, None, None)
            .await
    }

    async fn fail_with_options_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.fail_with_options_inner(
            job_id,
            worker_id,
            error,
            retry_after_secs,
            retryable,
            expected_attempt,
            expected_dispatch_generation,
        )
        .await
    }

    async fn release_lease(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.release_lease_with_delay(job_id, worker_id, std::time::Duration::ZERO, None, None)
            .await
    }

    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: std::time::Duration,
    ) -> CoreResult<()> {
        self.release_lease_with_delay(job_id, worker_id, delay, None, None)
            .await
    }

    async fn release_lease_after_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: std::time::Duration,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.release_lease_with_delay(
            job_id,
            worker_id,
            delay,
            expected_attempt,
            expected_dispatch_generation,
        )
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

    async fn enqueue_chunk_fanout(
        &self,
        parent_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        parent_meta_json: Option<&str>,
        chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        self.enqueue_chunk_fanout_inner(
            parent_job_id,
            worker_id,
            expected_attempt,
            None,
            parent_meta_json,
            chunks,
        )
        .await
    }

    async fn enqueue_chunk_fanout_fenced(
        &self,
        parent_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        expected_dispatch_generation: Option<u32>,
        parent_meta_json: Option<&str>,
        chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        self.enqueue_chunk_fanout_inner(
            parent_job_id,
            worker_id,
            expected_attempt,
            expected_dispatch_generation,
            parent_meta_json,
            chunks,
        )
        .await
    }

    async fn try_complete_chunk_and_enqueue_stitch(
        &self,
        chunk_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.try_complete_chunk_and_enqueue_stitch_inner(
            chunk_job_id,
            worker_id,
            expected_attempt,
            None,
            chunk_meta_json,
        )
        .await
    }

    async fn try_complete_chunk_and_enqueue_stitch_fenced(
        &self,
        chunk_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        expected_dispatch_generation: Option<u32>,
        chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.try_complete_chunk_and_enqueue_stitch_inner(
            chunk_job_id,
            worker_id,
            expected_attempt,
            expected_dispatch_generation,
            chunk_meta_json,
        )
        .await
    }
}

impl SqliteJobQueue {
    async fn heartbeat_checked_inner(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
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
                 WHERE id = ?3
                   AND status = 'leased'
                   AND claimed_by = ?4
                   AND lease_expires_at IS NOT NULL
                   AND lease_expires_at > ?2
                   AND (?5 IS NULL OR attempts = ?5)
                   AND (?6 IS NULL OR dispatch_generation = ?6)",
            )
            .bind(&lease_expires_ts)
            .bind(&now_ts)
            .bind(job_id)
            .bind(worker_id)
            .bind(expected_attempt.map(i64::from))
            .bind(expected_dispatch_generation.map(i64::from))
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

    async fn complete_inner(
        &self,
        job_id: &str,
        worker_id: &str,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let now_ts = to_sqlite_ts(Utc::now());

            let result = sqlx::query(
                "UPDATE jobs
                 SET status = 'completed',
                     lease_expires_at = NULL,
                     updated_at = ?1
                 WHERE id = ?2
                   AND status = 'leased'
                   AND claimed_by = ?3
                   AND (?4 IS NULL OR attempts = ?4)
                   AND (?5 IS NULL OR dispatch_generation = ?5)",
            )
            .bind(&now_ts)
            .bind(job_id)
            .bind(worker_id)
            .bind(expected_attempt.map(i64::from))
            .bind(expected_dispatch_generation.map(i64::from))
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

    #[allow(clippy::too_many_arguments)]
    async fn fail_with_options_inner(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        validate_non_empty(worker_id, "worker_id")?;

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let row = sqlx::query(
                "SELECT status, claimed_by, attempts, max_attempts, dispatch_generation, parent_job_id
                 FROM jobs WHERE id = ?1",
            )
            .bind(job_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?
            .ok_or_else(|| CoreError::NotFound(format!("job '{job_id}'")))?;

            let status: String = row.try_get("status").map_err(map_sqlx_err)?;
            let claimed_by: Option<String> = row.try_get("claimed_by").map_err(map_sqlx_err)?;
            let attempts: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
            let dispatch_generation: i64 =
                row.try_get("dispatch_generation").map_err(map_sqlx_err)?;
            let attempt_mismatch = expected_attempt.is_some_and(|exp| attempts != i64::from(exp));
            let gen_mismatch = expected_dispatch_generation
                .is_some_and(|exp| dispatch_generation != i64::from(exp));
            if status != "leased"
                || claimed_by.as_deref() != Some(worker_id)
                || attempt_mismatch
                || gen_mismatch
            {
                return Err(CoreError::Conflict(format!(
                    "job '{job_id}' cannot be failed by '{worker_id}' (status={status}, claimed_by={claimed_by:?}, attempts={attempts}, dispatch_generation={dispatch_generation})"
                )));
            }

            let max_attempts: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
            let parent_job_id: Option<String> = row.try_get("parent_job_id").map_err(map_sqlx_err)?;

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

            let updated = sqlx::query(
                "UPDATE jobs
                 SET status = ?1,
                     last_error = ?2,
                     claimed_by = NULL,
                     lease_expires_at = NULL,
                     next_run_at = ?3,
                     updated_at = ?4
                 WHERE id = ?5
                   AND status = 'leased'
                   AND claimed_by = ?6
                   AND (?7 IS NULL OR attempts = ?7)
                   AND (?8 IS NULL OR dispatch_generation = ?8)",
            )
            .bind(next_status)
            .bind(error)
            .bind(&next_run_ts)
            .bind(&now_ts)
            .bind(job_id)
            .bind(worker_id)
            .bind(expected_attempt.map(i64::from))
            .bind(expected_dispatch_generation.map(i64::from))
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            if updated.rows_affected() != 1 {
                return Err(CoreError::Conflict(format!(
                    "job '{job_id}' lease changed concurrently during fail"
                )));
            }

            if next_status == "dead" {
                if let Some(ref pid) = parent_job_id {
                    sqlx::query(
                        "UPDATE jobs
                         SET status = 'cancelled',
                             claimed_by = NULL,
                             lease_expires_at = NULL,
                             last_error = COALESCE(last_error, 'sibling distributed job dead-lettered'),
                             updated_at = ?1
                         WHERE parent_job_id = ?2 AND status IN ('pending', 'leased') AND id != ?3",
                    )
                    .bind(&now_ts)
                    .bind(pid)
                    .bind(job_id)
                    .execute(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;
                }
            }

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

    async fn enqueue_chunk_fanout_inner(
        &self,
        parent_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        expected_dispatch_generation: Option<u32>,
        parent_meta_json: Option<&str>,
        chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        validate_non_empty(parent_job_id, "parent_job_id")?;
        validate_non_empty(worker_id, "worker_id")?;
        if expected_attempt == 0 {
            return Err(CoreError::Validation(
                "expected_attempt must be at least 1".to_string(),
            ));
        }
        stream_core::validate_unique_chunk_fanout_indices(chunks)?;

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let parent_row = sqlx::query(
                "SELECT j.video_id, j.status, j.claimed_by, j.attempts, j.max_attempts, j.dispatch_generation, j.job_kind, v.status AS video_status
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE j.id = ?1",
            )
            .bind(parent_job_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?
            .ok_or_else(|| CoreError::NotFound(format!("job '{parent_job_id}'")))?;

            let status: String = parent_row.try_get("status").map_err(map_sqlx_err)?;
            let claimed_by: Option<String> = parent_row.try_get("claimed_by").map_err(map_sqlx_err)?;
            let attempts_raw: i64 = parent_row.try_get("attempts").map_err(map_sqlx_err)?;
            let max_attempts_raw: i64 = parent_row.try_get("max_attempts").map_err(map_sqlx_err)?;
            let dispatch_generation_raw: i64 =
                parent_row.try_get("dispatch_generation").map_err(map_sqlx_err)?;
            let job_kind: String = parent_row.try_get("job_kind").map_err(map_sqlx_err)?;
            let video_id: String = parent_row.try_get("video_id").map_err(map_sqlx_err)?;
            let video_status: String = parent_row.try_get("video_status").map_err(map_sqlx_err)?;
            let gen_mismatch = expected_dispatch_generation
                .is_some_and(|exp| dispatch_generation_raw != i64::from(exp));

            if status != "leased"
                || claimed_by.as_deref() != Some(worker_id)
                || attempts_raw != i64::from(expected_attempt)
                || gen_mismatch
            {
                return Err(CoreError::Conflict(format!(
                    "parent job '{parent_job_id}' lease mismatch for worker '{worker_id}' attempt {expected_attempt} (status={status}, claimed_by={claimed_by:?}, attempts={attempts_raw}, dispatch_generation={dispatch_generation_raw})"
                )));
            }
            if !matches!(job_kind.as_str(), "full" | "split") {
                return Err(CoreError::Conflict(format!(
                    "job '{parent_job_id}' with kind '{job_kind}' cannot fan out chunks"
                )));
            }
            if matches!(
                video_status.as_str(),
                "deleted" | "deleting" | "ready" | "failed"
            ) {
                return Err(CoreError::Conflict(format!(
                    "video '{video_id}' is in terminal status '{video_status}'"
                )));
            }

            let now_ts = to_sqlite_ts(Utc::now());
            let updated = sqlx::query(
                "UPDATE jobs
                 SET status = 'completed',
                     job_kind = 'split',
                     lease_expires_at = NULL,
                     chunk_meta_json = COALESCE(?1, chunk_meta_json),
                     updated_at = ?2
                 WHERE id = ?3
                   AND status = 'leased'
                   AND claimed_by = ?4
                   AND attempts = ?5
                   AND (?6 IS NULL OR dispatch_generation = ?6)",
            )
            .bind(parent_meta_json)
            .bind(&now_ts)
            .bind(parent_job_id)
            .bind(worker_id)
            .bind(i64::from(expected_attempt))
            .bind(expected_dispatch_generation.map(i64::from))
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            if updated.rows_affected() != 1 {
                return Err(CoreError::Conflict(format!(
                    "parent job '{parent_job_id}' changed concurrently during fan-out"
                )));
            }

            let mut created = Vec::with_capacity(chunks.len());
            for chunk in chunks {
                let child_id = stream_core::new_id();
                let row = sqlx::query(
                    "INSERT INTO jobs (
                        id, video_id, source_key, status, attempts, max_attempts,
                        claimed_by, lease_expires_at, next_run_at, last_error,
                        parent_job_id, job_kind, chunk_index, chunk_meta_json,
                        created_at, updated_at
                    ) VALUES (
                        ?1, ?2, ?3, 'pending', 0, ?4,
                        NULL, NULL, ?5, NULL,
                        ?6, 'chunk', ?7, ?8,
                        ?5, ?5
                    )
                    RETURNING id, video_id, source_key, attempts, max_attempts,
                              dispatch_generation, claimed_by, lease_expires_at, next_run_at, last_error,
                              parent_job_id, job_kind, chunk_index, chunk_meta_json,
                              created_at, updated_at",
                )
                .bind(&child_id)
                .bind(&video_id)
                .bind(&chunk.chunk_source_key)
                .bind(max_attempts_raw)
                .bind(&now_ts)
                .bind(parent_job_id)
                .bind(i64::from(chunk.chunk_index))
                .bind(&chunk.chunk_meta_json)
                .fetch_one(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
                created.push(row_to_transcode_job(&row)?);
            }
            Ok(created)
        }
        .await;

        match res {
            Ok(created) => {
                tx.commit().await?;
                Ok(created)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn try_complete_chunk_and_enqueue_stitch_inner(
        &self,
        chunk_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        expected_dispatch_generation: Option<u32>,
        chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        validate_non_empty(chunk_job_id, "chunk_job_id")?;
        validate_non_empty(worker_id, "worker_id")?;
        if expected_attempt == 0 {
            return Err(CoreError::Validation(
                "expected_attempt must be at least 1".to_string(),
            ));
        }

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let chunk_row = sqlx::query(
                "SELECT j.video_id, j.status, j.claimed_by, j.attempts, j.max_attempts,
                        j.dispatch_generation, j.parent_job_id, j.job_kind, j.chunk_index, v.status AS video_status
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE j.id = ?1",
            )
            .bind(chunk_job_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?
            .ok_or_else(|| CoreError::NotFound(format!("job '{chunk_job_id}'")))?;

            let status: String = chunk_row.try_get("status").map_err(map_sqlx_err)?;
            let claimed_by: Option<String> = chunk_row.try_get("claimed_by").map_err(map_sqlx_err)?;
            let attempts_raw: i64 = chunk_row.try_get("attempts").map_err(map_sqlx_err)?;
            let max_attempts_raw: i64 = chunk_row.try_get("max_attempts").map_err(map_sqlx_err)?;
            let dispatch_generation_raw: i64 =
                chunk_row.try_get("dispatch_generation").map_err(map_sqlx_err)?;
            let job_kind: String = chunk_row.try_get("job_kind").map_err(map_sqlx_err)?;
            let parent_job_id: Option<String> =
                chunk_row.try_get("parent_job_id").map_err(map_sqlx_err)?;
            let video_id: String = chunk_row.try_get("video_id").map_err(map_sqlx_err)?;
            let video_status: String = chunk_row.try_get("video_status").map_err(map_sqlx_err)?;
            let gen_mismatch = expected_dispatch_generation
                .is_some_and(|exp| dispatch_generation_raw != i64::from(exp));

            if status != "leased"
                || claimed_by.as_deref() != Some(worker_id)
                || attempts_raw != i64::from(expected_attempt)
                || gen_mismatch
            {
                return Err(CoreError::Conflict(format!(
                    "chunk job '{chunk_job_id}' lease mismatch for worker '{worker_id}' attempt {expected_attempt} (status={status}, claimed_by={claimed_by:?}, attempts={attempts_raw}, dispatch_generation={dispatch_generation_raw})"
                )));
            }
            if job_kind != "chunk" {
                return Err(CoreError::Conflict(format!(
                    "job '{chunk_job_id}' is '{job_kind}', expected 'chunk'"
                )));
            }
            let Some(parent_job_id) = parent_job_id.filter(|s| !s.trim().is_empty()) else {
                return Err(CoreError::Validation(format!(
                    "chunk job '{chunk_job_id}' is missing parent_job_id"
                )));
            };

            let now_ts = to_sqlite_ts(Utc::now());
            let updated = sqlx::query(
                "UPDATE jobs
                 SET status = 'completed',
                     lease_expires_at = NULL,
                     chunk_meta_json = ?1,
                     updated_at = ?2
                 WHERE id = ?3
                   AND status = 'leased'
                   AND claimed_by = ?4
                   AND attempts = ?5
                   AND (?6 IS NULL OR dispatch_generation = ?6)
                   AND job_kind = 'chunk'",
            )
            .bind(chunk_meta_json)
            .bind(&now_ts)
            .bind(chunk_job_id)
            .bind(worker_id)
            .bind(i64::from(expected_attempt))
            .bind(expected_dispatch_generation.map(i64::from))
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            if updated.rows_affected() != 1 {
                return Err(CoreError::Conflict(format!(
                    "chunk job '{chunk_job_id}' changed concurrently during completion"
                )));
            }

            let counts_row = sqlx::query(
                "SELECT COUNT(*) AS total,
                        SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_cnt
                 FROM jobs
                 WHERE parent_job_id = ?1 AND job_kind = 'chunk'",
            )
            .bind(&parent_job_id)
            .fetch_one(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            let total: i64 = counts_row.try_get("total").map_err(map_sqlx_err)?;
            let completed_cnt: i64 = counts_row
                .try_get::<Option<i64>, _>("completed_cnt")
                .map_err(map_sqlx_err)?
                .unwrap_or(0);

            if total > 0 && video_status == "processing" {
                let chunk_pct = (20 + ((completed_cnt * 60) / total)).clamp(20, 80);
                let stage_detail = if completed_cnt >= total {
                    "stitching_chunks".to_string()
                } else {
                    format!("transcoding_chunks ({completed_cnt}/{total})")
                };
                sqlx::query(
                    "UPDATE videos
                     SET progress_pct = CASE WHEN progress_pct < ?1 THEN ?1 ELSE progress_pct END,
                         stage_detail = ?2,
                         updated_at = ?3
                     WHERE id = ?4 AND status = 'processing'",
                )
                .bind(chunk_pct)
                .bind(&stage_detail)
                .bind(&now_ts)
                .bind(&video_id)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
            }

            if total == 0
                || completed_cnt < total
                || matches!(
                    video_status.as_str(),
                    "deleted" | "deleting" | "failed" | "ready"
                )
            {
                return Ok(None);
            }

            let parent_row = sqlx::query(
                "SELECT source_key, chunk_meta_json FROM jobs WHERE id = ?1 LIMIT 1",
            )
            .bind(&parent_job_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            let (parent_source_key, parent_meta_raw) = match parent_row {
                Some(r) => (
                    r.try_get::<String, _>("source_key").map_err(map_sqlx_err)?,
                    r.try_get::<Option<String>, _>("chunk_meta_json")
                        .map_err(map_sqlx_err)?,
                ),
                None => (String::new(), None),
            };

            let mut stitch_meta: DistributedChunkMeta = parent_meta_raw
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();

            let sibling_rows = sqlx::query(
                "SELECT chunk_index, chunk_meta_json
                 FROM jobs
                 WHERE parent_job_id = ?1 AND job_kind = 'chunk'
                 ORDER BY chunk_index ASC, id ASC",
            )
            .bind(&parent_job_id)
            .fetch_all(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let mut completed_chunks = Vec::with_capacity(sibling_rows.len());
            for sib in sibling_rows {
                let c_idx_raw: Option<i64> = sib.try_get("chunk_index").map_err(map_sqlx_err)?;
                let c_idx = u32::try_from(c_idx_raw.unwrap_or(0)).unwrap_or(0);
                let sib_meta_raw: Option<String> =
                    sib.try_get("chunk_meta_json").map_err(map_sqlx_err)?;
                let sib_meta: DistributedChunkMeta = sib_meta_raw
                    .as_deref()
                    .and_then(|s| serde_json::from_str(s).ok())
                    .unwrap_or_default();
                completed_chunks.push(CompletedChunkOutputs {
                    chunk_index: c_idx,
                    tracks: sib_meta.chunk_output_keys,
                    stage_timings_ms: sib_meta.stage_timings_ms,
                });
            }
            completed_chunks.sort_by_key(|c| c.chunk_index);
            stitch_meta.completed_chunks = completed_chunks;
            stitch_meta.total_chunks = Some(stitch_meta.completed_chunks.len() as u32);
            let stitch_meta_json = serde_json::to_string(&stitch_meta).map_err(|err| {
                CoreError::External(format!("failed serializing stitch chunk_meta_json: {err}"))
            })?;

            let stitch_id = stream_core::new_id();
            let inserted = sqlx::query(
                "INSERT INTO jobs (
                    id, video_id, source_key, status, attempts, max_attempts,
                    claimed_by, lease_expires_at, next_run_at, last_error,
                    parent_job_id, job_kind, chunk_index, chunk_meta_json,
                    created_at, updated_at
                ) VALUES (
                    ?1, ?2, ?3, 'pending', 0, ?4,
                    NULL, NULL, ?5, NULL,
                    ?6, 'stitch', NULL, ?7,
                    ?5, ?5
                )
                ON CONFLICT (parent_job_id) WHERE job_kind = 'stitch' AND parent_job_id IS NOT NULL DO NOTHING
                RETURNING id, video_id, source_key, attempts, max_attempts,
                          dispatch_generation, claimed_by, lease_expires_at, next_run_at, last_error,
                          parent_job_id, job_kind, chunk_index, chunk_meta_json,
                          created_at, updated_at",
            )
            .bind(&stitch_id)
            .bind(&video_id)
            .bind(&parent_source_key)
            .bind(max_attempts_raw)
            .bind(&now_ts)
            .bind(&parent_job_id)
            .bind(&stitch_meta_json)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            inserted.as_ref().map(row_to_transcode_job).transpose()
        }
        .await;

        match res {
            Ok(maybe_stitch) => {
                tx.commit().await?;
                Ok(maybe_stitch)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }
}

impl SqliteJobQueue {
    async fn release_lease_with_delay(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: std::time::Duration,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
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
                     dispatch_generation = dispatch_generation + 1,
                     claimed_by = NULL,
                     lease_expires_at = NULL,
                     next_run_at = ?1,
                     updated_at = ?2
                 WHERE id = ?3
                   AND status = 'leased'
                   AND claimed_by = ?4
                   AND (?5 IS NULL OR attempts = ?5)
                   AND (?6 IS NULL OR dispatch_generation = ?6)",
            )
            .bind(&next_run_ts)
            .bind(&now_ts)
            .bind(job_id)
            .bind(worker_id)
            .bind(expected_attempt.map(i64::from))
            .bind(expected_dispatch_generation.map(i64::from))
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
                "SELECT j.id, j.video_id, j.attempts, j.max_attempts, j.claimed_by,
                        j.job_kind, j.parent_job_id, v.status AS video_status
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
                let job_kind: String = row.try_get("job_kind").map_err(map_sqlx_err)?;
                let parent_job_id: Option<String> =
                    row.try_get("parent_job_id").map_err(map_sqlx_err)?;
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
                    let new_gen: Option<i64> = sqlx::query_scalar(
                        "UPDATE jobs
                         SET status = 'pending',
                             claimed_by = NULL,
                             lease_expires_at = NULL,
                             next_run_at = ?1,
                             last_error = COALESCE(NULLIF(last_error, ''), ?2),
                             dispatch_generation = dispatch_generation + 1,
                             updated_at = ?3
                         WHERE id = ?4 AND status = 'leased'
                         RETURNING dispatch_generation",
                    )
                    .bind(&next_run_ts)
                    .bind(&requeue_msg)
                    .bind(&now_ts)
                    .bind(&job_id)
                    .fetch_optional(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;

                    if let Some(gen) = new_gen {
                        if matches!(job_kind.as_str(), "chunk" | "stitch") {
                            sqlx::query(
                                "UPDATE videos
                                 SET stage_detail = 'worker chunk lease expired; re-queued',
                                     updated_at = ?1
                                 WHERE id = ?2 AND status = 'processing'",
                            )
                            .bind(&now_ts)
                            .bind(&video_id)
                            .execute(tx.conn())
                            .await
                            .map_err(map_sqlx_err)?;
                        } else {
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
                        }
                        report
                            .requeued_generations
                            .insert(job_id.clone(), u32::try_from(gen.max(1)).unwrap_or(u32::MAX));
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
                            report.dead_lettered.push((job_id.clone(), video_id, dead_msg));
                        }
                        if let Some(ref pid) = parent_job_id {
                            sqlx::query(
                                "UPDATE jobs
                                 SET status = 'cancelled',
                                     claimed_by = NULL,
                                     lease_expires_at = NULL,
                                     last_error = COALESCE(last_error, 'sibling distributed job dead-lettered'),
                                     updated_at = ?1
                                 WHERE parent_job_id = ?2 AND status IN ('pending', 'leased') AND id != ?3",
                            )
                            .bind(&now_ts)
                            .bind(pid)
                            .bind(&job_id)
                            .execute(tx.conn())
                            .await
                            .map_err(map_sqlx_err)?;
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
        if let Err(err) = sqlx::query("COMMIT").execute(&mut *conn).await {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            return Err(map_sqlx_err(err));
        }
        Ok(())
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
            } else if let Some(code) = db_err.code() {
                CoreError::Database(format!("[SQLSTATE:{code}] {}", db_err.message()))
            } else {
                CoreError::Database(db_err.message().to_string())
            }
        }
        sqlx::Error::PoolTimedOut => CoreError::Database(format!("[SQLSTATE:POOL_TIMEOUT] {err}")),
        sqlx::Error::Io(_) => CoreError::Database(format!("[SQLSTATE:IO] {err}")),
        other => CoreError::Database(other.to_string()),
    }
}

fn row_to_transcode_job(row: &SqliteRow) -> CoreResult<TranscodeJob> {
    let attempts_raw: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let max_attempts_raw: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
    let dispatch_generation_raw: i64 = row
        .try_get("dispatch_generation")
        .map_err(map_sqlx_err)?;
    let lease_expires_at_raw: Option<String> =
        row.try_get("lease_expires_at").map_err(map_sqlx_err)?;
    let next_run_at_raw: String = row.try_get("next_run_at").map_err(map_sqlx_err)?;
    let created_at_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_at_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;
    let parent_job_id: Option<String> = row.try_get("parent_job_id").unwrap_or(None);
    let job_kind: String = row
        .try_get::<String, _>("job_kind")
        .unwrap_or_else(|_| "full".to_string());
    let chunk_index_raw: Option<i64> = row.try_get("chunk_index").unwrap_or(None);
    let chunk_index = chunk_index_raw
        .map(|v| i64_to_u32(v, "chunk_index"))
        .transpose()?;
    let chunk_meta_json: Option<String> = row.try_get("chunk_meta_json").unwrap_or(None);

    Ok(TranscodeJob {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        source_key: row.try_get("source_key").map_err(map_sqlx_err)?,
        attempts: i64_to_u32(attempts_raw, "attempts")?,
        max_attempts: i64_to_u32(max_attempts_raw, "max_attempts")?,
        dispatch_generation: i64_to_u32(dispatch_generation_raw, "dispatch_generation")?,
        claimed_by: row.try_get("claimed_by").map_err(map_sqlx_err)?,
        lease_expires_at: lease_expires_at_raw
            .as_deref()
            .map(|raw| from_sqlite_ts(raw, "lease_expires_at"))
            .transpose()?,
        next_run_at: from_sqlite_ts(&next_run_at_raw, "next_run_at")?,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        parent_job_id,
        job_kind,
        chunk_index,
        chunk_meta_json,
        created_at: from_sqlite_ts(&created_at_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_at_raw, "updated_at")?,
    })
}

#[cfg(test)]
mod tests {
    use super::ImmediateTx;
    use sqlx::sqlite::SqlitePoolOptions;

    #[tokio::test]
    async fn immediate_tx_rolls_back_instead_of_leaking_connection_on_commit_error() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE parents (id INTEGER PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE children (
                id INTEGER PRIMARY KEY,
                parent_id INTEGER REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut tx = ImmediateTx::begin(&pool).await.unwrap();
        sqlx::query("INSERT INTO children (id, parent_id) VALUES (1, 999)")
            .execute(tx.conn())
            .await
            .unwrap();
        assert!(
            tx.commit().await.is_err(),
            "deferred FK constraint must fail COMMIT"
        );

        let tx2 = ImmediateTx::begin(&pool).await.expect(
            "pooled connection must be rolled back on COMMIT failure so subsequent BEGIN IMMEDIATE succeeds",
        );
        tx2.rollback().await;
    }
}
