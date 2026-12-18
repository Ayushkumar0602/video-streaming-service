//! PostgreSQL-backed [`MetadataStore`] implementation with embedded migrations and row-level locking.

use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use stream_core::{
    new_id, validate_tenant_quota_id, AdminJobRecord, AdminOverviewSnapshot, AdminUploadRecord,
    AdminVideoRecord, AdminWorkerRecord, ApiKeyRecord, AudioCodec, AuditEvent, AuthPolicyState,
    Codec, CoreError, CoreResult, DatabaseConfig, DeletionJobRecord, DeletionJobStatus,
    DeploymentManifestRecord, ExecutionLogEntry, ExecutionLogFilter, FinalizeVideoCompletion,
    IdempotencyRecord, JobQueueSummary, MaintenanceLockGuard, ManifestMode, MetadataStore,
    Rendition, RuntimePolicySnapshot, SourceType, StorageKeys, StorageProfileRecord,
    TenantQuotaPolicy, TenantUsageSummary, UploadBacklogSummary, UploadPartRecord,
    UploadResumptionMeta, UploadSession, VideoAsset, VideoCursor, VideoLibrarySummary, VideoStatus,
    WebhookEvent, WebhookOutboxEntry, WebhookOutboxStatus,
};
use tracing::{debug, info};

use crate::{
    compute_oldest_queued_age_secs, compute_upload_stalled_expired, deserialize_auth_policy_json,
    deserialize_roles_json, deserialize_runtime_policy_parts, i64_to_u64, is_lease_expired_at,
    map_sqlx_err, merge_stage_timing_json, normalize_admin_job_status,
    normalize_admin_upload_status_filter, normalize_log_level, parse_admin_job_status_filter,
    serialize_auth_policy_json, serialize_roles_json, serialize_runtime_policy_parts, u64_to_i64,
    upload_expiry_cutoff, validate_admin_job_cancel_preconditions,
    validate_admin_job_retry_preconditions, validate_create_video_inputs, validate_stage_key,
    MAINTENANCE_LEASE_SECS, OUTBOX_LEASE_SECS,
};

static PG_MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations_postgres");

/// Internal parameter object for [`PostgresMetadataStore::commit_upload_chunk_inner`].
struct PgChunkCommit<'a> {
    upload_id: &'a str,
    writer_token: &'a str,
    expected_offset: u64,
    new_offset: u64,
    completed_at: Option<DateTime<Utc>>,
    part: Option<&'a UploadPartRecord>,
    release_lease: bool,
    enforce_storage_quota: bool,
}

/// Persistent PostgreSQL metadata store implementing [`MetadataStore`].
#[derive(Debug, Clone)]
pub struct PostgresMetadataStore {
    pool: PgPool,
}

impl PostgresMetadataStore {
    /// Connects a PostgreSQL connection pool using [`DatabaseConfig`] pool/timeout settings
    /// without running schema migrations (used by `stream-playback` and `stream-worker`).
    pub async fn connect_pool_only(cfg: &DatabaseConfig) -> CoreResult<Self> {
        let statement_timeout_ms = cfg
            .statement_timeout_secs
            .saturating_mul(1000)
            .min(i32::MAX as u64);
        let pool = PgPoolOptions::new()
            .min_connections(1)
            .max_connections(cfg.max_connections.max(1))
            .acquire_timeout(Duration::from_secs(cfg.acquire_timeout_secs.max(1)))
            .idle_timeout(Some(Duration::from_secs(300)))
            .max_lifetime(Some(Duration::from_secs(1800)))
            .test_before_acquire(true)
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    sqlx::query(&format!("SET statement_timeout = {statement_timeout_ms}"))
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("SET lock_timeout = 5000")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("SET idle_in_transaction_session_timeout = 30000")
                        .execute(&mut *conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(cfg.url.trim())
            .await
            .map_err(map_sqlx_err)?;

        info!(
            max_connections = cfg.max_connections,
            acquire_timeout_secs = cfg.acquire_timeout_secs,
            statement_timeout_secs = cfg.statement_timeout_secs,
            "postgres metadata pool ready"
        );
        Ok(Self { pool })
    }

    /// Connects a read-only/pool-only PostgreSQL [`PostgresMetadataStore`] without running migrations.
    pub async fn connect_readonly_or_pool(cfg: &DatabaseConfig) -> CoreResult<Self> {
        Self::connect_pool_only(cfg).await
    }

    /// Connects using [`DatabaseConfig`] pool/timeout settings and applies PostgreSQL migrations.
    pub async fn connect_and_migrate(cfg: &DatabaseConfig) -> CoreResult<Self> {
        let store = Self::connect_pool_only(cfg).await?;

        PG_MIGRATOR.run(&store.pool).await.map_err(|err| {
            CoreError::Database(format!("failed to run postgres migrations: {err}"))
        })?;

        info!(
            max_connections = cfg.max_connections,
            acquire_timeout_secs = cfg.acquire_timeout_secs,
            statement_timeout_secs = cfg.statement_timeout_secs,
            "postgres metadata store migrated and ready"
        );
        Ok(store)
    }

    /// Convenience helper connecting directly from a PostgreSQL URL using default pool tuning.
    pub async fn connect_url_and_migrate(database_url: &str) -> CoreResult<Self> {
        let cfg = DatabaseConfig {
            url: database_url.to_string(),
            ..DatabaseConfig::default()
        };
        Self::connect_and_migrate(&cfg).await
    }

    /// Returns a reference to the underlying PostgreSQL connection pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    async fn begin_tx(&self) -> CoreResult<Transaction<'_, Postgres>> {
        self.pool.begin().await.map_err(map_sqlx_err)
    }

    async fn commit_upload_chunk_inner(&self, commit: PgChunkCommit<'_>) -> CoreResult<()> {
        retry_pg_transient(|| self.commit_upload_chunk_once(&commit)).await
    }

    async fn commit_upload_chunk_once(&self, commit: &PgChunkCommit<'_>) -> CoreResult<()> {
        let PgChunkCommit {
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            completed_at,
            part,
            release_lease,
            enforce_storage_quota,
        } = *commit;

        if writer_token.trim().is_empty() {
            return Err(CoreError::Validation(
                "writer_token must not be empty".to_string(),
            ));
        }
        let expected_i64 = u64_to_i64(expected_offset, "expected_offset")?;
        let new_i64 = u64_to_i64(new_offset, "new_offset")?;
        if let Some(p) = part {
            if p.upload_id != upload_id {
                return Err(CoreError::Validation(format!(
                    "upload part upload_id '{}' does not match '{upload_id}'",
                    p.upload_id
                )));
            }
            u32_to_i32(p.part_number, "part_number")?;
            u64_to_i64(p.offset_start, "offset_start")?;
            u64_to_i64(p.size_bytes, "size_bytes")?;
        }

        let now = Utc::now();
        let mut tx = self.begin_tx().await?;

        // Lock hierarchy: tenant_usage_counters -> videos -> upload_sessions -> upload_parts.
        // Read current upload offset without FOR UPDATE first, then lock/increment the counter row.
        let mut tenant_for_counter: Option<String> = None;
        let mut delta_storage_bytes: u64 = 0;
        let row = sqlx::query(
            "SELECT u.total_bytes, u.received_bytes, v.tenant_id
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id
             WHERE u.id = $1",
        )
        .bind(upload_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if let Some(r) = row {
            let prev_total = i64_to_u64(
                r.try_get("total_bytes").map_err(map_sqlx_err)?,
                "total_bytes",
            )?;
            let prev_recv = i64_to_u64(
                r.try_get("received_bytes").map_err(map_sqlx_err)?,
                "received_bytes",
            )?;
            let tenant_opt: Option<String> = r.try_get("tenant_id").map_err(map_sqlx_err)?;
            tenant_for_counter = tenant_opt;
            let prev_reserved = prev_total.max(prev_recv);
            delta_storage_bytes = new_offset.saturating_sub(prev_reserved);
        }

        if delta_storage_bytes > 0 {
            let scoped = tenant_for_counter
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let max_bytes = if enforce_storage_quota {
                resolve_effective_tenant_quota_pg_tx(&mut tx, scoped)
                    .await?
                    .and_then(|p| p.max_storage_bytes)
            } else {
                None
            };
            adjust_tenant_storage_pg_tx(
                &mut tx,
                scoped,
                i64::try_from(delta_storage_bytes).unwrap_or(i64::MAX),
                max_bytes,
                now,
            )
            .await?;
        }

        let result = sqlx::query(
            "UPDATE upload_sessions
            SET received_bytes = $1,
                completed = CASE WHEN $2::timestamptz IS NOT NULL THEN TRUE ELSE completed END,
                completed_at = COALESCE($2, completed_at),
                in_flight_token = CASE WHEN $7 THEN NULL ELSE in_flight_token END,
                in_flight_expires_at = CASE WHEN $7 THEN NULL ELSE in_flight_expires_at END,
                updated_at = $3
            WHERE id = $4
              AND completed = FALSE
              AND received_bytes = $5
              AND in_flight_token = $6",
        )
        .bind(new_i64)
        .bind(completed_at)
        .bind(now)
        .bind(upload_id)
        .bind(expected_i64)
        .bind(writer_token)
        .bind(release_lease)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if result.rows_affected() == 0 {
            let exists: Option<String> =
                sqlx::query_scalar("SELECT id FROM upload_sessions WHERE id = $1")
                    .bind(upload_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(map_sqlx_err)?;
            return if exists.is_none() {
                Err(CoreError::NotFound(format!("upload session '{upload_id}'")))
            } else {
                Err(CoreError::Conflict(format!(
                    "upload '{upload_id}' writer lease lost or state changed"
                )))
            };
        }

        if let Some(p) = part {
            let part_number = u32_to_i32(p.part_number, "part_number")?;
            let offset_start = u64_to_i64(p.offset_start, "offset_start")?;
            let size_bytes = u64_to_i64(p.size_bytes, "size_bytes")?;

            sqlx::query(
                "INSERT INTO upload_parts (
                    upload_id, part_number, storage_key, offset_start, size_bytes, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT(upload_id, part_number) DO UPDATE SET
                    storage_key = EXCLUDED.storage_key,
                    offset_start = EXCLUDED.offset_start,
                    size_bytes = EXCLUDED.size_bytes,
                    created_at = EXCLUDED.created_at",
            )
            .bind(&p.upload_id)
            .bind(part_number)
            .bind(&p.storage_key)
            .bind(offset_start)
            .bind(size_bytes)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        }

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }
}

#[async_trait]
impl MetadataStore for PostgresMetadataStore {
    async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()> {
        self.check_and_reserve_tenant_quota(asset, upload, None)
            .await
            .map(|_| ())
    }

    async fn create_video_idempotent(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: &IdempotencyRecord,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        self.check_and_reserve_tenant_quota(asset, upload, Some(idempotency))
            .await
    }

    async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset> {
        let row = sqlx::query(
            "SELECT
                id, tenant_id, title, original_filename, source_type, manifest_mode,
                status, progress_pct, stage_detail, source_key, hls_master_key, dash_manifest_key,
                poster_key, storyboard_key, has_dash, duration_secs, source_width, source_height,
                webhook_url, error_message, storage_location, encryption_mode, created_at, updated_at
            FROM videos
            WHERE id = $1",
        )
        .bind(video_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        match row {
            Some(row) => row_to_video_asset(&row),
            None => Err(CoreError::NotFound(format!("video '{video_id}'"))),
        }
    }

    async fn list_videos(&self, limit: u32, offset: u32) -> CoreResult<Vec<VideoAsset>> {
        self.list_videos_scoped(None, None, limit, offset).await
    }

    async fn list_videos_scoped(
        &self,
        tenant_id: Option<&str>,
        cursor: Option<&VideoCursor>,
        limit: u32,
        offset: u32,
    ) -> CoreResult<Vec<VideoAsset>> {
        let rows = match (tenant_id, cursor) {
            (Some(tid), Some(cur)) => {
                sqlx::query(
                    "SELECT
                        id, tenant_id, title, original_filename, source_type, manifest_mode,
                        status, progress_pct, stage_detail, source_key, hls_master_key, dash_manifest_key,
                        poster_key, storyboard_key, has_dash, duration_secs, source_width, source_height,
                        webhook_url, error_message, storage_location, encryption_mode, created_at, updated_at
                    FROM videos
                    WHERE status NOT IN ('deleted', 'deleting')
                      AND tenant_id = $1
                      AND (created_at, id) < ($2, $3)
                    ORDER BY created_at DESC, id DESC
                    LIMIT $4",
                )
                .bind(tid)
                .bind(cur.created_at)
                .bind(&cur.id)
                .bind(i64::from(limit))
                .fetch_all(&self.pool)
                .await
                .map_err(map_sqlx_err)?
            }
            (None, Some(cur)) => {
                sqlx::query(
                    "SELECT
                        id, tenant_id, title, original_filename, source_type, manifest_mode,
                        status, progress_pct, stage_detail, source_key, hls_master_key, dash_manifest_key,
                        poster_key, storyboard_key, has_dash, duration_secs, source_width, source_height,
                        webhook_url, error_message, storage_location, encryption_mode, created_at, updated_at
                    FROM videos
                    WHERE status NOT IN ('deleted', 'deleting')
                      AND (created_at, id) < ($1, $2)
                    ORDER BY created_at DESC, id DESC
                    LIMIT $3",
                )
                .bind(cur.created_at)
                .bind(&cur.id)
                .bind(i64::from(limit))
                .fetch_all(&self.pool)
                .await
                .map_err(map_sqlx_err)?
            }
            (Some(tid), None) => {
                sqlx::query(
                    "SELECT
                        id, tenant_id, title, original_filename, source_type, manifest_mode,
                        status, progress_pct, stage_detail, source_key, hls_master_key, dash_manifest_key,
                        poster_key, storyboard_key, has_dash, duration_secs, source_width, source_height,
                        webhook_url, error_message, storage_location, encryption_mode, created_at, updated_at
                    FROM videos
                    WHERE status NOT IN ('deleted', 'deleting')
                      AND tenant_id = $1
                    ORDER BY created_at DESC, id DESC
                    LIMIT $2 OFFSET $3",
                )
                .bind(tid)
                .bind(i64::from(limit))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await
                .map_err(map_sqlx_err)?
            }
            (None, None) => {
                sqlx::query(
                    "SELECT
                        id, tenant_id, title, original_filename, source_type, manifest_mode,
                        status, progress_pct, stage_detail, source_key, hls_master_key, dash_manifest_key,
                        poster_key, storyboard_key, has_dash, duration_secs, source_width, source_height,
                        webhook_url, error_message, storage_location, encryption_mode, created_at, updated_at
                    FROM videos
                    WHERE status NOT IN ('deleted', 'deleting')
                    ORDER BY created_at DESC, id DESC
                    LIMIT $1 OFFSET $2",
                )
                .bind(i64::from(limit))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await
                .map_err(map_sqlx_err)?
            }
        };

        rows.iter().map(row_to_video_asset).collect()
    }

    async fn transition_video_status(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
    ) -> CoreResult<()> {
        self.transition_video_status_with_outbox(video_id, next, progress_pct, error_message, None)
            .await
    }

    async fn transition_video_status_with_outbox(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
        outbox: Option<&WebhookOutboxEntry>,
    ) -> CoreResult<()> {
        if let Some(pct) = progress_pct {
            if pct > 100 {
                return Err(CoreError::Validation(format!(
                    "progress_pct {pct} exceeds 100"
                )));
            }
        }

        let mut tx = self.begin_tx().await?;
        let current_str: Option<String> =
            sqlx::query_scalar("SELECT status FROM videos WHERE id = $1 FOR UPDATE")
                .bind(video_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;

        let Some(current_str) = current_str else {
            return Err(CoreError::NotFound(format!("video '{video_id}'")));
        };

        let current = VideoStatus::from_str(&current_str)?;
        current.transition_to(next)?;

        let clear_error = error_message.is_none() && next == VideoStatus::Ready;
        let next_stage = match next {
            VideoStatus::Uploading => Some("uploading"),
            VideoStatus::Queued => Some("queued"),
            VideoStatus::Processing => None,
            VideoStatus::Ready => Some("ready"),
            VideoStatus::Failed => Some("failed"),
            VideoStatus::Deleting => Some("deleting"),
            VideoStatus::Deleted => None,
        };
        let now = Utc::now();

        sqlx::query(
            "UPDATE videos
            SET status = $1,
                progress_pct = COALESCE($2, progress_pct),
                stage_detail = COALESCE($3, stage_detail),
                error_message = CASE
                    WHEN $4::text IS NOT NULL THEN $4
                    WHEN $5 THEN NULL
                    ELSE error_message
                END,
                updated_at = $6
            WHERE id = $7",
        )
        .bind(next.as_str())
        .bind(progress_pct.map(i32::from))
        .bind(next_stage)
        .bind(error_message)
        .bind(clear_error)
        .bind(now)
        .bind(video_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if let Some(entry) = outbox {
            insert_webhook_outbox_tx(&mut tx, entry).await?;
        }

        tx.commit().await.map_err(map_sqlx_err)?;
        debug!(
            video_id,
            next = next.as_str(),
            "transitioned video status (pg)"
        );
        Ok(())
    }

    async fn set_video_stage_progress(
        &self,
        video_id: &str,
        progress_pct: u8,
        stage_detail: Option<&str>,
    ) -> CoreResult<()> {
        if progress_pct > 100 {
            return Err(CoreError::Validation(format!(
                "progress_pct {progress_pct} exceeds 100"
            )));
        }
        let now = Utc::now();
        let res = sqlx::query(
            "UPDATE videos
            SET progress_pct = $1,
                stage_detail = COALESCE($2, stage_detail),
                updated_at = $3
            WHERE id = $4 AND status = 'processing'",
        )
        .bind(i32::from(progress_pct))
        .bind(stage_detail)
        .bind(now)
        .bind(video_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        if res.rows_affected() == 0 {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM videos WHERE id = $1")
                    .bind(video_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(map_sqlx_err)?;
            return match status {
                None => Err(CoreError::NotFound(format!("video '{video_id}'"))),
                Some(s) => Err(CoreError::InvalidState {
                    from: s,
                    to: VideoStatus::Processing.as_str().to_string(),
                }),
            };
        }
        Ok(())
    }

    async fn set_video_metadata(
        &self,
        video_id: &str,
        duration_secs: f64,
        width: u32,
        height: u32,
        has_dash: bool,
    ) -> CoreResult<()> {
        if !duration_secs.is_finite() || duration_secs < 0.0 {
            return Err(CoreError::Validation(format!(
                "invalid duration_secs '{duration_secs}'"
            )));
        }

        let hls_master_key = StorageKeys::cmaf_master_hls(video_id)?;
        let dash_manifest_key = if has_dash {
            Some(StorageKeys::cmaf_manifest_dash(video_id)?)
        } else {
            None
        };
        let poster_key = StorageKeys::poster_thumbnail(video_id)?;
        let width_i32 = u32_to_i32(width, "source_width")?;
        let height_i32 = u32_to_i32(height, "source_height")?;
        let now = Utc::now();

        let result = sqlx::query(
            "UPDATE videos
            SET duration_secs = $1,
                source_width = $2,
                source_height = $3,
                has_dash = $4,
                hls_master_key = $5,
                dash_manifest_key = $6,
                poster_key = $7,
                updated_at = $8
            WHERE id = $9",
        )
        .bind(duration_secs)
        .bind(width_i32)
        .bind(height_i32)
        .bind(has_dash)
        .bind(hls_master_key)
        .bind(dash_manifest_key)
        .bind(poster_key)
        .bind(now)
        .bind(video_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        if result.rows_affected() == 0 {
            return Err(CoreError::NotFound(format!("video '{video_id}'")));
        }
        Ok(())
    }

    async fn set_video_encryption_mode(
        &self,
        video_id: &str,
        encryption_mode: &str,
    ) -> CoreResult<()> {
        let normalized = encryption_mode.trim().to_ascii_lowercase();
        let mode_val = if normalized.is_empty() {
            "none".to_string()
        } else {
            normalized
        };
        let result = sqlx::query(
            "UPDATE videos
             SET encryption_mode = $1,
                 updated_at = $2
             WHERE id = $3",
        )
        .bind(mode_val)
        .bind(Utc::now())
        .bind(video_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        if result.rows_affected() == 0 {
            return Err(CoreError::NotFound(format!("video '{video_id}'")));
        }
        Ok(())
    }

    async fn set_storyboard_key(
        &self,
        video_id: &str,
        storyboard_key: Option<&str>,
    ) -> CoreResult<()> {
        let now = Utc::now();
        let result = sqlx::query(
            "UPDATE videos
            SET storyboard_key = $1,
                updated_at = $2
            WHERE id = $3",
        )
        .bind(storyboard_key)
        .bind(now)
        .bind(video_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        if result.rows_affected() == 0 {
            return Err(CoreError::NotFound(format!("video '{video_id}'")));
        }
        Ok(())
    }

    async fn save_renditions(&self, video_id: &str, renditions: &[Rendition]) -> CoreResult<()> {
        for rendition in renditions {
            if rendition.video_id != video_id {
                return Err(CoreError::Validation(format!(
                    "rendition '{}' belongs to video '{}', expected '{video_id}'",
                    rendition.id, rendition.video_id
                )));
            }
        }
        retry_pg_transient(|| self.save_renditions_once(video_id, renditions)).await
    }

    async fn get_renditions(&self, video_id: &str) -> CoreResult<Vec<Rendition>> {
        let rows = sqlx::query(
            "SELECT
                id, video_id, profile_name, codec, audio_codec, width, height,
                bitrate_kbps, audio_kbps, playlist_key, size_bytes, created_at
            FROM renditions
            WHERE video_id = $1
            ORDER BY height ASC, bitrate_kbps ASC, id ASC",
        )
        .bind(video_id)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_rendition).collect()
    }

    async fn get_upload_session(&self, upload_id: &str) -> CoreResult<UploadSession> {
        let row = sqlx::query(
            "SELECT
                id, video_id, target_key, storage_upload_id, total_bytes,
                received_bytes, completed, created_at, updated_at
            FROM upload_sessions
            WHERE id = $1",
        )
        .bind(upload_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        match row {
            Some(row) => row_to_upload_session(&row),
            None => Err(CoreError::NotFound(format!("upload session '{upload_id}'"))),
        }
    }

    async fn get_upload_by_video(&self, video_id: &str) -> CoreResult<Option<UploadSession>> {
        let row = sqlx::query(
            "SELECT
                id, video_id, target_key, storage_upload_id, total_bytes,
                received_bytes, completed, created_at, updated_at
            FROM upload_sessions
            WHERE video_id = $1
            ORDER BY created_at DESC, id DESC
            LIMIT 1",
        )
        .bind(video_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_upload_session).transpose()
    }

    async fn update_upload_offset(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<DateTime<Utc>>,
    ) -> CoreResult<()> {
        retry_pg_transient(|| {
            self.update_upload_offset_once(upload_id, bytes_received, completed_at)
        })
        .await
    }

    async fn acquire_upload_writer(
        &self,
        upload_id: &str,
        expected_offset: u64,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()> {
        if writer_token.trim().is_empty() {
            return Err(CoreError::Validation(
                "writer_token must not be empty".to_string(),
            ));
        }
        let expected_i64 = u64_to_i64(expected_offset, "expected_offset")?;
        let now = Utc::now();
        let expires_at = now + chrono::Duration::seconds(lease_secs);

        let mut tx = self.begin_tx().await?;
        let result = sqlx::query(
            "UPDATE upload_sessions
            SET in_flight_token = $1,
                in_flight_expires_at = $2,
                updated_at = $3
            WHERE id = $4
              AND completed = FALSE
              AND received_bytes = $5
              AND (in_flight_token IS NULL OR in_flight_expires_at <= $3)",
        )
        .bind(writer_token)
        .bind(expires_at)
        .bind(now)
        .bind(upload_id)
        .bind(expected_i64)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if result.rows_affected() == 1 {
            tx.commit().await.map_err(map_sqlx_err)?;
            return Ok(());
        }

        let row = sqlx::query(
            "SELECT completed, received_bytes, in_flight_token
            FROM upload_sessions
            WHERE id = $1",
        )
        .bind(upload_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let Some(row) = row else {
            return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
        };

        let completed: bool = row.try_get("completed").map_err(map_sqlx_err)?;
        let received_bytes: i64 = row.try_get("received_bytes").map_err(map_sqlx_err)?;
        let active_token: Option<String> = row.try_get("in_flight_token").map_err(map_sqlx_err)?;

        if completed {
            return Err(CoreError::Conflict(format!(
                "upload '{upload_id}' is already completed"
            )));
        }
        if received_bytes != expected_i64 {
            return Err(CoreError::Conflict(format!(
                "upload offset mismatch: expected {received_bytes}, got {expected_offset}"
            )));
        }
        if active_token.is_some() {
            return Err(CoreError::Conflict(format!(
                "upload '{upload_id}' already has an active writer"
            )));
        }
        Err(CoreError::Conflict(format!(
            "upload '{upload_id}' writer lease could not be acquired"
        )))
    }

    async fn renew_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()> {
        if writer_token.trim().is_empty() {
            return Err(CoreError::Validation(
                "writer_token must not be empty".to_string(),
            ));
        }
        let now = Utc::now();
        let expires_at = now + chrono::Duration::seconds(lease_secs);

        let mut tx = self.begin_tx().await?;
        let result = sqlx::query(
            "UPDATE upload_sessions
            SET in_flight_expires_at = $1,
                updated_at = $2
            WHERE id = $3
              AND completed = FALSE
              AND in_flight_token = $4",
        )
        .bind(expires_at)
        .bind(now)
        .bind(upload_id)
        .bind(writer_token)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if result.rows_affected() == 1 {
            tx.commit().await.map_err(map_sqlx_err)?;
            return Ok(());
        }

        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM upload_sessions WHERE id = $1")
                .bind(upload_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        if exists.is_none() {
            Err(CoreError::NotFound(format!("upload session '{upload_id}'")))
        } else {
            Err(CoreError::Conflict(format!(
                "upload '{upload_id}' writer lease lost or already completed"
            )))
        }
    }

    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.commit_upload_chunk_inner(PgChunkCommit {
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            completed_at: None,
            part,
            release_lease: false,
            enforce_storage_quota: false,
        })
        .await
    }

    async fn record_upload_chunk_with_quota_check(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.commit_upload_chunk_inner(PgChunkCommit {
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            completed_at: None,
            part,
            release_lease: false,
            enforce_storage_quota: true,
        })
        .await
    }

    async fn commit_upload_chunk_and_release(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        completed_at: Option<DateTime<Utc>>,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.commit_upload_chunk_inner(PgChunkCommit {
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            completed_at,
            part,
            release_lease: true,
            enforce_storage_quota: false,
        })
        .await
    }

    async fn release_upload_writer(&self, upload_id: &str, writer_token: &str) -> CoreResult<()> {
        if writer_token.trim().is_empty() {
            return Err(CoreError::Validation(
                "writer_token must not be empty".to_string(),
            ));
        }
        let now = Utc::now();
        sqlx::query(
            "UPDATE upload_sessions
            SET in_flight_token = NULL,
                in_flight_expires_at = NULL,
                updated_at = $1
            WHERE id = $2 AND in_flight_token = $3",
        )
        .bind(now)
        .bind(upload_id)
        .bind(writer_token)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn mark_upload_expired(&self, upload_id: &str, writer_token: &str) -> CoreResult<()> {
        if writer_token.trim().is_empty() {
            return Err(CoreError::Validation(
                "writer_token must not be empty".to_string(),
            ));
        }
        retry_pg_transient(|| self.mark_upload_expired_once(upload_id, writer_token)).await
    }

    async fn list_upload_parts(&self, upload_id: &str) -> CoreResult<Vec<UploadPartRecord>> {
        let rows = sqlx::query(
            "SELECT upload_id, part_number, storage_key, offset_start, size_bytes
            FROM upload_parts
            WHERE upload_id = $1
            ORDER BY part_number ASC",
        )
        .bind(upload_id)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_upload_part).collect()
    }

    async fn find_expired_uploads(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<UploadSession>> {
        let now = Utc::now();
        let rows = sqlx::query(
            "SELECT
                u.id, u.video_id, u.target_key, u.storage_upload_id, u.total_bytes,
                u.received_bytes, u.completed, u.created_at, u.updated_at
            FROM upload_sessions u
            INNER JOIN videos v ON v.id = u.video_id
            WHERE u.completed = FALSE
              AND v.status = 'uploading'
              AND (
                  (u.expires_at IS NOT NULL AND u.expires_at <= $2)
                  OR (
                      u.expires_at IS NULL
                      AND (
                          (u.last_activity_at IS NOT NULL AND u.last_activity_at < $1)
                          OR (u.last_activity_at IS NULL AND u.updated_at < $1)
                      )
                  )
              )
              AND (u.in_flight_token IS NULL OR u.in_flight_expires_at <= $2)
            ORDER BY u.expires_at ASC NULLS LAST, u.updated_at ASC, u.id ASC
            LIMIT $3
            FOR UPDATE OF u SKIP LOCKED",
        )
        .bind(older_than)
        .bind(now)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_upload_session).collect()
    }

    async fn get_idempotency_record(
        &self,
        tenant_scope: &str,
        idempotency_key: &str,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        let row = sqlx::query(
            "SELECT tenant_scope, idempotency_key, request_hash, response_status, response_body, created_at, expires_at
            FROM idempotency_keys
            WHERE tenant_scope = $1 AND idempotency_key = $2",
        )
        .bind(tenant_scope)
        .bind(idempotency_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let Some(row) = row else {
            return Ok(None);
        };
        let record = row_to_idempotency_record(&row)?;
        if record.expires_at <= Utc::now() {
            return Ok(None);
        }
        Ok(Some(record))
    }

    async fn put_idempotency_record(&self, record: &IdempotencyRecord) -> CoreResult<()> {
        let now = Utc::now();
        let mut tx = self.begin_tx().await?;

        let existing = sqlx::query(
            "SELECT tenant_scope, idempotency_key, request_hash, response_status, response_body, created_at, expires_at
            FROM idempotency_keys
            WHERE tenant_scope = $1 AND idempotency_key = $2
            FOR UPDATE",
        )
        .bind(&record.tenant_scope)
        .bind(&record.idempotency_key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if let Some(row) = existing {
            let parsed = row_to_idempotency_record(&row)?;
            if parsed.expires_at > now {
                return Err(CoreError::Conflict(
                    "idempotency key already exists".to_string(),
                ));
            }
        }

        if !upsert_idempotency_record_tx(&mut tx, record, now).await? {
            return Err(CoreError::Conflict(
                "idempotency key already exists".to_string(),
            ));
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn prune_expired_idempotency_keys(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<u64> {
        let result = sqlx::query(
            "DELETE FROM idempotency_keys
            WHERE (tenant_scope, idempotency_key) IN (
                SELECT tenant_scope, idempotency_key
                FROM idempotency_keys
                WHERE expires_at <= $1
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )",
        )
        .bind(now)
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(result.rows_affected())
    }

    async fn enqueue_webhook_outbox(&self, entry: &WebhookOutboxEntry) -> CoreResult<()> {
        let mut tx = self.begin_tx().await?;
        insert_webhook_outbox_tx(&mut tx, entry).await?;
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        let claim_until = now + chrono::Duration::seconds(OUTBOX_LEASE_SECS);
        let batch_token = new_id();
        let rows = sqlx::query(
            "WITH picked AS (
                SELECT w.id
                FROM webhook_outbox w
                INNER JOIN videos v ON v.id = w.video_id
                WHERE w.status = 'pending'
                  AND w.next_attempt_at <= $1
                  AND v.status NOT IN ('deleted', 'deleting')
                ORDER BY w.next_attempt_at ASC, w.created_at ASC, w.id ASC
                FOR UPDATE OF w SKIP LOCKED
                LIMIT $2
            )
            UPDATE webhook_outbox u
            SET next_attempt_at = $3,
                lease_token = $4 || ':' || u.id,
                updated_at = $1
            FROM picked
            WHERE u.id = picked.id
            RETURNING u.id, u.video_id, u.event_type, u.target_url, u.payload_json, u.status,
                      u.attempts, u.max_attempts, u.next_attempt_at, u.lease_token, u.last_error,
                      u.created_at, u.updated_at",
        )
        .bind(now)
        .bind(i64::from(limit))
        .bind(claim_until)
        .bind(&batch_token)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let mut entries = Vec::with_capacity(rows.len());
        for row in &rows {
            entries.push(row_to_webhook_outbox(row)?);
        }
        Ok(entries)
    }

    async fn mark_webhook_delivered(&self, id: &str, lease_token: &str) -> CoreResult<bool> {
        let now = Utc::now();
        let result = sqlx::query(
            "UPDATE webhook_outbox
            SET status = 'delivered',
                lease_token = NULL,
                last_error = NULL,
                updated_at = $1
            WHERE id = $2
              AND status = 'pending'
              AND lease_token = $3",
        )
        .bind(now)
        .bind(id)
        .bind(lease_token)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        Ok(result.rows_affected() == 1)
    }

    async fn reschedule_webhook_outbox(
        &self,
        id: &str,
        lease_token: &str,
        attempts: u32,
        next_attempt_at: DateTime<Utc>,
        last_error: &str,
        dead_letter: bool,
    ) -> CoreResult<bool> {
        let now = Utc::now();
        let attempts_i32 = u32_to_i32(attempts, "attempts")?;
        let status = if dead_letter {
            WebhookOutboxStatus::DeadLetter.as_str()
        } else {
            WebhookOutboxStatus::Pending.as_str()
        };

        let result = sqlx::query(
            "UPDATE webhook_outbox
            SET status = $1,
                attempts = $2,
                next_attempt_at = $3,
                lease_token = NULL,
                last_error = $4,
                updated_at = $5
            WHERE id = $6
              AND status = 'pending'
              AND lease_token = $7",
        )
        .bind(status)
        .bind(attempts_i32)
        .bind(next_attempt_at)
        .bind(last_error)
        .bind(now)
        .bind(id)
        .bind(lease_token)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        Ok(result.rows_affected() == 1)
    }

    async fn health_check(&self) -> CoreResult<()> {
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .map(|_| ())
            .map_err(map_sqlx_err)
    }

    async fn record_audit_event(&self, event: &AuditEvent) -> CoreResult<()> {
        sqlx::query(
            "INSERT INTO audit_events (
                id, occurred_at, actor_subject, actor_role, tenant_id,
                action, target_type, target_id, outcome, source_ip, metadata_json
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(&event.id)
        .bind(event.occurred_at)
        .bind(&event.actor_subject)
        .bind(&event.actor_role)
        .bind(&event.tenant_id)
        .bind(&event.action)
        .bind(&event.target_type)
        .bind(&event.target_id)
        .bind(&event.outcome)
        .bind(&event.source_ip)
        .bind(&event.metadata_json)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn list_audit_events(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AuditEvent>> {
        let limit_i64 = i64::from(limit.clamp(1, 500));
        let rows = match tenant_id {
            Some(tid) => sqlx::query(
                "SELECT id, occurred_at, actor_subject, actor_role, tenant_id,
                            action, target_type, target_id, outcome, source_ip, metadata_json
                     FROM audit_events
                     WHERE tenant_id = $1
                     ORDER BY occurred_at DESC, id DESC
                     LIMIT $2",
            )
            .bind(tid)
            .bind(limit_i64)
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx_err)?,
            None => sqlx::query(
                "SELECT id, occurred_at, actor_subject, actor_role, tenant_id,
                            action, target_type, target_id, outcome, source_ip, metadata_json
                     FROM audit_events
                     ORDER BY occurred_at DESC, id DESC
                     LIMIT $1",
            )
            .bind(limit_i64)
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx_err)?,
        };
        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            events.push(AuditEvent {
                id: row.try_get("id").map_err(map_sqlx_err)?,
                occurred_at: row.try_get("occurred_at").map_err(map_sqlx_err)?,
                actor_subject: row.try_get("actor_subject").map_err(map_sqlx_err)?,
                actor_role: row.try_get("actor_role").map_err(map_sqlx_err)?,
                tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
                action: row.try_get("action").map_err(map_sqlx_err)?,
                target_type: row.try_get("target_type").map_err(map_sqlx_err)?,
                target_id: row.try_get("target_id").map_err(map_sqlx_err)?,
                outcome: row.try_get("outcome").map_err(map_sqlx_err)?,
                source_ip: row.try_get("source_ip").map_err(map_sqlx_err)?,
                metadata_json: row.try_get("metadata_json").map_err(map_sqlx_err)?,
            });
        }
        Ok(events)
    }

    async fn list_storage_profiles(&self) -> CoreResult<Vec<StorageProfileRecord>> {
        let rows = sqlx::query(
            "SELECT id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
             FROM storage_profiles
             ORDER BY created_at ASC, id ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(pg_row_to_storage_profile).collect()
    }

    async fn get_storage_profile(&self, id: &str) -> CoreResult<Option<StorageProfileRecord>> {
        let row = sqlx::query(
            "SELECT id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
             FROM storage_profiles
             WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(pg_row_to_storage_profile).transpose()
    }

    async fn upsert_storage_profile(
        &self,
        profile: &StorageProfileRecord,
        expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileRecord> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let existing = sqlx::query(
            "SELECT version, created_at FROM storage_profiles WHERE id = $1 FOR UPDATE",
        )
        .bind(&profile.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let (next_version, created_at, is_insert) = match (existing, expected_version) {
            (Some(row), Some(exp)) => {
                let current_ver: i64 = row.try_get("version").map_err(map_sqlx_err)?;
                if current_ver != exp {
                    return Err(CoreError::Conflict(format!(
                        "storage profile '{}' version mismatch (expected {}, found {})",
                        profile.id, exp, current_ver
                    )));
                }
                let created_at: DateTime<Utc> = row.try_get("created_at").map_err(map_sqlx_err)?;
                (current_ver.saturating_add(1), created_at, false)
            }
            (Some(row), None) => {
                let current_ver: i64 = row.try_get("version").map_err(map_sqlx_err)?;
                let created_at: DateTime<Utc> = row.try_get("created_at").map_err(map_sqlx_err)?;
                (current_ver.saturating_add(1), created_at, false)
            }
            (None, Some(exp)) if exp > 0 => {
                return Err(CoreError::NotFound(format!(
                    "storage profile '{}' (expected version {exp})",
                    profile.id
                )));
            }
            (None, _) => (profile.version.max(1), profile.created_at, true),
        };

        if profile.is_default_upload {
            clear_pg_default_for_tenant(&mut tx, profile.tenant_id.as_deref()).await?;
        }

        if is_insert {
            sqlx::query(
                "INSERT INTO storage_profiles (
                    id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            )
            .bind(&profile.id)
            .bind(&profile.tenant_id)
            .bind(&profile.provider)
            .bind(&profile.config_json)
            .bind(&profile.encrypted_secrets_json)
            .bind(profile.is_default_upload)
            .bind(profile.enabled)
            .bind(next_version)
            .bind(profile.last_verified_at)
            .bind(created_at)
            .bind(profile.updated_at)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        } else {
            sqlx::query(
                "UPDATE storage_profiles
                 SET tenant_id = $2,
                     provider = $3,
                     config_json = $4,
                     encrypted_secrets_json = $5,
                     is_default_upload = $6,
                     enabled = $7,
                     version = $8,
                     last_verified_at = $9,
                     updated_at = $10
                 WHERE id = $1",
            )
            .bind(&profile.id)
            .bind(&profile.tenant_id)
            .bind(&profile.provider)
            .bind(&profile.config_json)
            .bind(&profile.encrypted_secrets_json)
            .bind(profile.is_default_upload)
            .bind(profile.enabled)
            .bind(next_version)
            .bind(profile.last_verified_at)
            .bind(profile.updated_at)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        }

        let updated_row = sqlx::query(
            "SELECT id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
             FROM storage_profiles
             WHERE id = $1",
        )
        .bind(&profile.id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        pg_row_to_storage_profile(&updated_row)
    }

    async fn set_default_storage_profile(
        &self,
        id: &str,
        tenant_id: Option<&str>,
    ) -> CoreResult<StorageProfileRecord> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let existing = sqlx::query(
            "SELECT id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
             FROM storage_profiles
             WHERE id = $1
             FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("storage profile '{id}'")))?;

        let record = pg_row_to_storage_profile(&existing)?;
        if record.tenant_id.as_deref() != tenant_id {
            return Err(CoreError::Forbidden(format!(
                "storage profile '{id}' does not belong to requested tenant scope"
            )));
        }

        clear_pg_default_for_tenant(&mut tx, tenant_id).await?;
        let updated_row = sqlx::query(
            "UPDATE storage_profiles
             SET is_default_upload = TRUE,
                 version = version + 1,
                 updated_at = $2
             WHERE id = $1
             RETURNING id, tenant_id, provider, config_json, encrypted_secrets_json,
                       is_default_upload, enabled, version, last_verified_at, created_at, updated_at",
        )
        .bind(id)
        .bind(Utc::now())
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        pg_row_to_storage_profile(&updated_row)
    }

    async fn delete_storage_profile(&self, id: &str) -> CoreResult<bool> {
        let res = sqlx::query("DELETE FROM storage_profiles WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn list_deployment_manifests(
        &self,
        limit: u32,
    ) -> CoreResult<Vec<DeploymentManifestRecord>> {
        let rows = sqlx::query(
            "SELECT version, checksum_sha256, manifest_yaml, applied_by, applied_at, status
             FROM deployment_manifests
             ORDER BY version DESC
             LIMIT $1",
        )
        .bind(i64::from(limit.clamp(1, 200)))
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(pg_row_to_deployment_manifest).collect()
    }

    async fn get_deployment_manifest(
        &self,
        version: i64,
    ) -> CoreResult<Option<DeploymentManifestRecord>> {
        let row = sqlx::query(
            "SELECT version, checksum_sha256, manifest_yaml, applied_by, applied_at, status
             FROM deployment_manifests
             WHERE version = $1",
        )
        .bind(version)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(pg_row_to_deployment_manifest).transpose()
    }

    async fn get_active_deployment_manifest(&self) -> CoreResult<Option<DeploymentManifestRecord>> {
        let row = sqlx::query(
            "SELECT version, checksum_sha256, manifest_yaml, applied_by, applied_at, status
             FROM deployment_manifests
             WHERE status = 'active'
             ORDER BY version DESC
             LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(pg_row_to_deployment_manifest).transpose()
    }

    async fn save_deployment_manifest(
        &self,
        checksum_sha256: &str,
        manifest_yaml: &str,
        applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        sqlx::query(
            "UPDATE deployment_manifests SET status = 'superseded' WHERE status = 'active'",
        )
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let row = sqlx::query(
            "INSERT INTO deployment_manifests (
                checksum_sha256, manifest_yaml, applied_by, applied_at, status
            ) VALUES ($1, $2, $3, $4, 'active')
            RETURNING version, checksum_sha256, manifest_yaml, applied_by, applied_at, status",
        )
        .bind(checksum_sha256)
        .bind(manifest_yaml)
        .bind(applied_by)
        .bind(Utc::now())
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        pg_row_to_deployment_manifest(&row)
    }

    async fn rollback_deployment_manifest(
        &self,
        version: i64,
        applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let target = sqlx::query(
            "SELECT checksum_sha256, manifest_yaml FROM deployment_manifests WHERE version = $1",
        )
        .bind(version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("deployment manifest version {version}")))?;

        let checksum: String = target.try_get("checksum_sha256").map_err(map_sqlx_err)?;
        let manifest_yaml: String = target.try_get("manifest_yaml").map_err(map_sqlx_err)?;

        sqlx::query(
            "UPDATE deployment_manifests SET status = 'superseded' WHERE status = 'active'",
        )
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let inserted = sqlx::query(
            "INSERT INTO deployment_manifests (
                checksum_sha256, manifest_yaml, applied_by, applied_at, status
            ) VALUES ($1, $2, $3, $4, 'active')
            RETURNING version, checksum_sha256, manifest_yaml, applied_by, applied_at, status",
        )
        .bind(checksum)
        .bind(manifest_yaml)
        .bind(applied_by)
        .bind(Utc::now())
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        pg_row_to_deployment_manifest(&inserted)
    }

    async fn get_runtime_policy(&self) -> CoreResult<Option<RuntimePolicySnapshot>> {
        let row = sqlx::query(
            "SELECT media_json, auth_json, dispatch_json, extras_json, version, updated_at
             FROM runtime_policies
             WHERE id = 'active'",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(pg_row_to_runtime_policy).transpose()
    }

    async fn upsert_runtime_policy(
        &self,
        policy: &RuntimePolicySnapshot,
    ) -> CoreResult<RuntimePolicySnapshot> {
        let (media_json, auth_json, dispatch_json, extras_json) =
            serialize_runtime_policy_parts(policy)?;
        let row = sqlx::query(
            "INSERT INTO runtime_policies (
                id, media_json, auth_json, dispatch_json, extras_json, version, updated_at
            ) VALUES ('active', $1, $2, $3, $4, 1, $5)
            ON CONFLICT(id) DO UPDATE SET
                media_json = EXCLUDED.media_json,
                auth_json = EXCLUDED.auth_json,
                dispatch_json = EXCLUDED.dispatch_json,
                extras_json = EXCLUDED.extras_json,
                version = runtime_policies.version + 1,
                updated_at = EXCLUDED.updated_at
            RETURNING media_json, auth_json, dispatch_json, extras_json, version, updated_at",
        )
        .bind(&media_json)
        .bind(&auth_json)
        .bind(&dispatch_json)
        .bind(&extras_json)
        .bind(Utc::now())
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        pg_row_to_runtime_policy(&row)
    }

    async fn count_active_videos_by_storage(&self, storage_location: &str) -> CoreResult<u64> {
        let normalized = storage_location.trim().to_ascii_lowercase();
        if normalized.is_empty() {
            return Ok(0);
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
             FROM videos
             WHERE LOWER(storage_location) = $1 AND status != 'deleted'",
        )
        .bind(&normalized)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        i64_to_u64(count, "active_video_count")
    }

    async fn get_admin_overview(&self, now: DateTime<Utc>) -> CoreResult<AdminOverviewSnapshot> {
        let expiry_cutoff = upload_expiry_cutoff(now);

        let job_row = sqlx::query(
            "SELECT
                COUNT(*) FILTER (WHERE status IN ('pending', 'queued')) AS queued,
                COUNT(*) FILTER (WHERE status IN ('leased', 'running')) AS running,
                COUNT(*) FILTER (WHERE status IN ('dead', 'failed')) AS failed,
                COUNT(*) FILTER (WHERE status = 'completed') AS completed,
                COUNT(*) FILTER (WHERE status = 'cancelled') AS cancelled,
                COUNT(*) FILTER (
                    WHERE status IN ('leased', 'running')
                      AND lease_expires_at IS NOT NULL
                      AND lease_expires_at > $1
                ) AS active_leases,
                COUNT(*) FILTER (
                    WHERE status IN ('leased', 'running')
                      AND lease_expires_at IS NOT NULL
                      AND lease_expires_at <= $1
                ) AS zombie_leases,
                MIN(created_at) FILTER (WHERE status IN ('pending', 'queued')) AS oldest_queued_created_at
             FROM jobs",
        )
        .bind(now)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let oldest_queued_created_at: Option<DateTime<Utc>> = job_row
            .try_get("oldest_queued_created_at")
            .map_err(map_sqlx_err)?;

        let queue = JobQueueSummary {
            queued: i64_to_u64(job_row.try_get("queued").map_err(map_sqlx_err)?, "queued")?,
            running: i64_to_u64(job_row.try_get("running").map_err(map_sqlx_err)?, "running")?,
            failed: i64_to_u64(job_row.try_get("failed").map_err(map_sqlx_err)?, "failed")?,
            completed: i64_to_u64(
                job_row.try_get("completed").map_err(map_sqlx_err)?,
                "completed",
            )?,
            cancelled: i64_to_u64(
                job_row.try_get("cancelled").map_err(map_sqlx_err)?,
                "cancelled",
            )?,
            active_leases: i64_to_u64(
                job_row.try_get("active_leases").map_err(map_sqlx_err)?,
                "active_leases",
            )?,
            oldest_queued_age_secs: compute_oldest_queued_age_secs(now, oldest_queued_created_at),
        };

        let upload_row = sqlx::query(
            "SELECT
                COUNT(*) FILTER (
                    WHERE u.completed = FALSE AND v.status = 'uploading'
                      AND NOT (
                          u.updated_at < $1
                          AND (u.in_flight_token IS NULL OR u.in_flight_expires_at <= $2)
                      )
                ) AS active_sessions,
                COUNT(*) FILTER (
                    WHERE u.completed = FALSE AND v.status = 'uploading'
                      AND u.updated_at < $1
                      AND (u.in_flight_token IS NULL OR u.in_flight_expires_at <= $2)
                ) AS expired_uncleaned
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id",
        )
        .bind(expiry_cutoff)
        .bind(now)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let uploads = UploadBacklogSummary {
            active_sessions: i64_to_u64(
                upload_row
                    .try_get("active_sessions")
                    .map_err(map_sqlx_err)?,
                "active_sessions",
            )?,
            expired_uncleaned: i64_to_u64(
                upload_row
                    .try_get("expired_uncleaned")
                    .map_err(map_sqlx_err)?,
                "expired_uncleaned",
            )?,
        };

        let video_row = sqlx::query(
            "SELECT
                COUNT(*) FILTER (WHERE status != 'deleted') AS total,
                COUNT(*) FILTER (WHERE status = 'ready') AS ready,
                COUNT(*) FILTER (WHERE status = 'processing') AS processing,
                COUNT(*) FILTER (WHERE status = 'failed') AS failed
             FROM videos",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let videos = VideoLibrarySummary {
            total: i64_to_u64(video_row.try_get("total").map_err(map_sqlx_err)?, "total")?,
            ready: i64_to_u64(video_row.try_get("ready").map_err(map_sqlx_err)?, "ready")?,
            processing: i64_to_u64(
                video_row.try_get("processing").map_err(map_sqlx_err)?,
                "processing",
            )?,
            failed: i64_to_u64(video_row.try_get("failed").map_err(map_sqlx_err)?, "failed")?,
        };

        let runtime_policy_version: Option<i64> =
            sqlx::query_scalar("SELECT version FROM runtime_policies WHERE id = 'active'")
                .fetch_optional(&self.pool)
                .await
                .map_err(map_sqlx_err)?;

        let zombie_leases = i64_to_u64(
            job_row.try_get("zombie_leases").map_err(map_sqlx_err)?,
            "zombie_leases",
        )?;
        let stale_worker_cutoff = now - chrono::Duration::seconds(90);
        let online_workers = i64_to_u64(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM worker_heartbeats WHERE last_heartbeat_at >= $1",
            )
            .bind(stale_worker_cutoff)
            .fetch_one(&self.pool)
            .await
            .map_err(map_sqlx_err)?,
            "online_workers",
        )?;
        let del_row = sqlx::query(
            "SELECT
                COUNT(*) FILTER (WHERE status IN ('pending', 'processing', 'failed')) AS pending,
                COUNT(*) FILTER (WHERE status = 'dead_letter') AS dead_letter
             FROM deletion_jobs",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        let deletion_pending = i64_to_u64(
            del_row.try_get("pending").map_err(map_sqlx_err)?,
            "deletion_pending",
        )?;
        let deletion_dead_letter = i64_to_u64(
            del_row.try_get("dead_letter").map_err(map_sqlx_err)?,
            "deletion_dead_letter",
        )?;
        let outbox_row = sqlx::query(
            "SELECT
                COUNT(*) FILTER (WHERE status = 'pending') AS pending,
                COUNT(*) FILTER (WHERE status = 'dead_letter') AS failed
             FROM webhook_outbox",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        let outbox_pending = i64_to_u64(
            outbox_row.try_get("pending").map_err(map_sqlx_err)?,
            "outbox_pending",
        )?;
        let outbox_failed = i64_to_u64(
            outbox_row.try_get("failed").map_err(map_sqlx_err)?,
            "outbox_failed",
        )?;

        Ok(AdminOverviewSnapshot {
            generated_at: now,
            server_mode: String::new(),
            database_backend: "postgres".to_string(),
            active_default_storage: String::new(),
            queue,
            uploads,
            videos,
            staging_pressure_active: false,
            cost_hints: Vec::new(),
            runtime_policy_version,
            zombie_leases,
            online_workers,
            deletion_pending,
            deletion_dead_letter,
            outbox_pending,
            outbox_failed,
        })
    }

    async fn list_admin_jobs(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AdminJobRecord>> {
        let canonical_filter = parse_admin_job_status_filter(status_filter)?;
        let clamped_limit = i64::from(limit.clamp(1, 200));
        let now = Utc::now();

        let rows = sqlx::query(
            "SELECT
                j.id AS job_id,
                j.video_id,
                j.status,
                j.attempts,
                j.max_attempts,
                j.claimed_by,
                j.lease_expires_at,
                j.last_error,
                j.job_kind,
                j.parent_job_id,
                j.chunk_index,
                j.dispatch_generation,
                v.stage_detail,
                COALESCE(v.progress_pct, 0) AS progress_pct,
                j.created_at,
                j.updated_at
             FROM jobs j
             LEFT JOIN videos v ON v.id = j.video_id
             WHERE ($1::text IS NULL
                OR ($1 = 'queued' AND j.status IN ('pending', 'queued'))
                OR ($1 = 'running' AND j.status IN ('leased', 'running'))
                OR ($1 = 'zombie' AND j.status IN ('leased', 'running') AND j.lease_expires_at IS NOT NULL AND j.lease_expires_at <= $3)
                OR ($1 = 'failed' AND j.status IN ('dead', 'failed'))
                OR ($1 = 'completed' AND j.status = 'completed')
                OR ($1 = 'cancelled' AND j.status = 'cancelled'))
             ORDER BY j.created_at DESC, j.id DESC
             LIMIT $2",
        )
        .bind(canonical_filter)
        .bind(clamped_limit)
        .bind(now)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter()
            .map(|r| pg_row_to_admin_job_record(r, now))
            .collect()
    }

    async fn list_admin_jobs_for_video(
        &self,
        video_id: &str,
        limit: u32,
    ) -> CoreResult<Vec<AdminJobRecord>> {
        let clamped_limit = i64::from(limit.clamp(1, 200));
        let now = Utc::now();
        let rows = sqlx::query(
            "SELECT
                j.id AS job_id,
                j.video_id,
                j.status,
                j.attempts,
                j.max_attempts,
                j.claimed_by,
                j.lease_expires_at,
                j.last_error,
                j.job_kind,
                j.parent_job_id,
                j.chunk_index,
                j.dispatch_generation,
                v.stage_detail,
                COALESCE(v.progress_pct, 0) AS progress_pct,
                j.created_at,
                j.updated_at
             FROM jobs j
             LEFT JOIN videos v ON v.id = j.video_id
             WHERE j.video_id = $1
             ORDER BY j.created_at DESC, j.id DESC
             LIMIT $2",
        )
        .bind(video_id)
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter()
            .map(|r| pg_row_to_admin_job_record(r, now))
            .collect()
    }

    async fn get_admin_job(&self, job_id: &str) -> CoreResult<Option<AdminJobRecord>> {
        let now = Utc::now();
        let row = sqlx::query(
            "SELECT
                j.id AS job_id,
                j.video_id,
                j.status,
                j.attempts,
                j.max_attempts,
                j.claimed_by,
                j.lease_expires_at,
                j.last_error,
                j.job_kind,
                j.parent_job_id,
                j.chunk_index,
                j.dispatch_generation,
                v.stage_detail,
                COALESCE(v.progress_pct, 0) AS progress_pct,
                j.created_at,
                j.updated_at
             FROM jobs j
             LEFT JOIN videos v ON v.id = j.video_id
             WHERE j.id = $1
             LIMIT 1",
        )
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref()
            .map(|r| pg_row_to_admin_job_record(r, now))
            .transpose()
    }

    async fn retry_admin_job(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        if job_id.trim().is_empty() {
            return Err(CoreError::Validation(
                "job_id must not be empty".to_string(),
            ));
        }

        retry_pg_transient(|| self.retry_admin_job_once(job_id, now)).await
    }

    async fn cancel_admin_job(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        if job_id.trim().is_empty() {
            return Err(CoreError::Validation(
                "job_id must not be empty".to_string(),
            ));
        }

        retry_pg_transient(|| self.cancel_admin_job_once(job_id, now)).await
    }

    async fn list_api_keys(&self) -> CoreResult<Vec<ApiKeyRecord>> {
        let rows = sqlx::query(
            "SELECT id, name, key_prefix, key_hash, roles_json, tenant_id, created_by,
                    created_at, expires_at, revoked_at, last_used_at
             FROM api_keys
             ORDER BY created_at DESC, id DESC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(pg_row_to_api_key).collect()
    }

    async fn create_api_key(&self, record: &ApiKeyRecord) -> CoreResult<()> {
        let roles_json = serialize_roles_json(&record.roles)?;
        sqlx::query(
            "INSERT INTO api_keys (
                id, name, key_prefix, key_hash, roles_json, tenant_id, created_by,
                created_at, expires_at, revoked_at, last_used_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(&record.id)
        .bind(&record.name)
        .bind(&record.key_prefix)
        .bind(&record.key_hash_hex)
        .bind(&roles_json)
        .bind(&record.tenant_id)
        .bind(&record.created_by)
        .bind(record.created_at)
        .bind(record.expires_at)
        .bind(record.revoked_at)
        .bind(record.last_used_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn revoke_api_key(&self, id: &str, now: DateTime<Utc>) -> CoreResult<bool> {
        let res =
            sqlx::query("UPDATE api_keys SET revoked_at = $1 WHERE id = $2 AND revoked_at IS NULL")
                .bind(now)
                .bind(id)
                .execute(&self.pool)
                .await
                .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn touch_api_key_last_used(&self, id: &str, now: DateTime<Utc>) -> CoreResult<()> {
        sqlx::query("UPDATE api_keys SET last_used_at = $1 WHERE id = $2")
            .bind(now)
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn get_auth_policy_state(&self) -> CoreResult<Option<AuthPolicyState>> {
        let row = sqlx::query(
            "SELECT policy_json, encrypted_secrets_json, version, updated_at
             FROM auth_policy_state
             WHERE id = 'active'",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        row.as_ref().map(pg_row_to_auth_policy_state).transpose()
    }

    async fn upsert_auth_policy_state(
        &self,
        policy: &AuthPolicyState,
    ) -> CoreResult<AuthPolicyState> {
        let policy_json = serialize_auth_policy_json(policy)?;
        let row = sqlx::query(
            "INSERT INTO auth_policy_state (
                id, policy_json, encrypted_secrets_json, version, updated_at
            ) VALUES ('active', $1, $2, 1, $3)
            ON CONFLICT(id) DO UPDATE SET
                policy_json = EXCLUDED.policy_json,
                encrypted_secrets_json = COALESCE(EXCLUDED.encrypted_secrets_json, auth_policy_state.encrypted_secrets_json),
                version = auth_policy_state.version + 1,
                updated_at = EXCLUDED.updated_at
            RETURNING policy_json, encrypted_secrets_json, version, updated_at",
        )
        .bind(&policy_json)
        .bind(&policy.encrypted_secrets_json)
        .bind(Utc::now())
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        pg_row_to_auth_policy_state(&row)
    }

    async fn save_upload_resumption_meta(&self, meta: &UploadResumptionMeta) -> CoreResult<()> {
        let tenant_clean = meta
            .tenant_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let fp_clean = meta
            .upload_fingerprint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        sqlx::query(
            "UPDATE upload_sessions
             SET tenant_id = $1,
                 upload_fingerprint = $2,
                 upload_strategy = $3,
                 multipart_upload_id = $4,
                 last_activity_at = $5,
                 expires_at = $6
             WHERE id = $7",
        )
        .bind(tenant_clean)
        .bind(fp_clean)
        .bind(meta.upload_strategy.trim())
        .bind(meta.multipart_upload_id.as_deref())
        .bind(meta.last_activity_at)
        .bind(meta.expires_at)
        .bind(&meta.upload_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn get_upload_resumption_meta(
        &self,
        upload_id: &str,
    ) -> CoreResult<Option<UploadResumptionMeta>> {
        let row = sqlx::query(
            "SELECT
                id, tenant_id, upload_fingerprint, upload_strategy, multipart_upload_id,
                COALESCE(last_activity_at, updated_at) AS last_activity_at,
                COALESCE(expires_at, updated_at) AS expires_at
             FROM upload_sessions
             WHERE id = $1",
        )
        .bind(upload_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        row.as_ref()
            .map(pg_row_to_upload_resumption_meta)
            .transpose()
    }

    async fn find_resumable_upload(
        &self,
        tenant_id: &str,
        upload_fingerprint: &str,
        total_bytes: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<Option<UploadSession>> {
        let fp = upload_fingerprint.trim();
        if fp.is_empty() {
            return Ok(None);
        }
        let tenant_norm = tenant_id.trim();
        let total_i64 = u64_to_i64(total_bytes, "total_bytes")?;

        let row = sqlx::query(
            "SELECT
                u.id, u.video_id, u.target_key, u.storage_upload_id, u.total_bytes,
                u.received_bytes, u.completed, u.created_at, u.updated_at
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id
             WHERE COALESCE(u.tenant_id, '') = $1
               AND u.upload_fingerprint = $2
               AND u.total_bytes = $3
               AND u.completed = FALSE
               AND v.status = 'uploading'
               AND (u.expires_at IS NULL OR u.expires_at > $4)
             ORDER BY COALESCE(u.last_activity_at, u.updated_at) DESC, u.created_at DESC, u.id DESC
             LIMIT 1",
        )
        .bind(tenant_norm)
        .bind(fp)
        .bind(total_i64)
        .bind(now)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        row.as_ref().map(row_to_upload_session).transpose()
    }

    async fn touch_upload_activity(
        &self,
        upload_id: &str,
        last_activity_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        sqlx::query(
            "UPDATE upload_sessions
             SET last_activity_at = $1,
                 expires_at = $2
             WHERE id = $3",
        )
        .bind(last_activity_at)
        .bind(expires_at)
        .bind(upload_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn upsert_multipart_part(&self, part: &UploadPartRecord) -> CoreResult<()> {
        let part_num = i32::try_from(part.part_number)
            .map_err(|_| CoreError::Validation("part_number out of i32 range".into()))?;
        let offset_i64 = u64_to_i64(part.offset_start, "offset_start")?;
        let size_i64 = u64_to_i64(part.size_bytes, "size_bytes")?;

        sqlx::query(
            "INSERT INTO upload_parts (upload_id, part_number, storage_key, offset_start, size_bytes, created_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT(upload_id, part_number) DO UPDATE SET
                 storage_key = EXCLUDED.storage_key,
                 offset_start = EXCLUDED.offset_start,
                 size_bytes = EXCLUDED.size_bytes",
        )
        .bind(&part.upload_id)
        .bind(part_num)
        .bind(&part.storage_key)
        .bind(offset_i64)
        .bind(size_i64)
        .bind(Utc::now())
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn upsert_multipart_parts_batch(&self, parts: &[UploadPartRecord]) -> CoreResult<()> {
        if parts.is_empty() {
            return Ok(());
        }
        let now = Utc::now();
        let mut tx = self.begin_tx().await?;
        for chunk in parts.chunks(2000) {
            let mut upload_ids = Vec::with_capacity(chunk.len());
            let mut part_nums = Vec::with_capacity(chunk.len());
            let mut storage_keys = Vec::with_capacity(chunk.len());
            let mut offsets = Vec::with_capacity(chunk.len());
            let mut sizes = Vec::with_capacity(chunk.len());
            for part in chunk {
                let pn = i32::try_from(part.part_number)
                    .map_err(|_| CoreError::Validation("part_number out of i32 range".into()))?;
                upload_ids.push(part.upload_id.as_str());
                part_nums.push(pn);
                storage_keys.push(part.storage_key.as_str());
                offsets.push(u64_to_i64(part.offset_start, "offset_start")?);
                sizes.push(u64_to_i64(part.size_bytes, "size_bytes")?);
            }
            sqlx::query(
                "INSERT INTO upload_parts (upload_id, part_number, storage_key, offset_start, size_bytes, created_at)
                 SELECT u_id, p_num, s_key, off_s, sz_b, $6
                 FROM UNNEST($1::text[], $2::int4[], $3::text[], $4::int8[], $5::int8[])
                    AS t(u_id, p_num, s_key, off_s, sz_b)
                 ON CONFLICT(upload_id, part_number) DO UPDATE SET
                     storage_key = EXCLUDED.storage_key,
                     offset_start = EXCLUDED.offset_start,
                     size_bytes = EXCLUDED.size_bytes",
            )
            .bind(&upload_ids)
            .bind(&part_nums)
            .bind(&storage_keys)
            .bind(&offsets)
            .bind(&sizes)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn enqueue_video_deletion(&self, job: &DeletionJobRecord) -> CoreResult<()> {
        retry_pg_transient(|| self.enqueue_video_deletion_once(job)).await
    }

    async fn claim_next_deletion_job(
        &self,
        now: DateTime<Utc>,
    ) -> CoreResult<Option<DeletionJobRecord>> {
        let stale_cutoff = now - chrono::Duration::seconds(300);
        let row = sqlx::query(
            "WITH candidate AS (
                 SELECT id
                 FROM deletion_jobs
                 WHERE (status IN ('pending', 'failed') AND next_retry_at <= $1)
                    OR (status = 'processing' AND updated_at <= $2)
                 ORDER BY next_retry_at ASC, created_at ASC, id ASC
                 FOR UPDATE SKIP LOCKED
                 LIMIT 1
             )
             UPDATE deletion_jobs
             SET status = 'processing',
                 attempts = attempts + 1,
                 updated_at = $1
             FROM candidate
             WHERE deletion_jobs.id = candidate.id
             RETURNING deletion_jobs.id, deletion_jobs.video_id, deletion_jobs.tenant_id,
                       deletion_jobs.storage_location, deletion_jobs.upload_id,
                       deletion_jobs.multipart_upload_id, deletion_jobs.status,
                       deletion_jobs.attempts, deletion_jobs.next_retry_at,
                       deletion_jobs.last_error, deletion_jobs.reclaimed_bytes,
                       deletion_jobs.created_at, deletion_jobs.updated_at",
        )
        .bind(now)
        .bind(stale_cutoff)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(pg_row_to_deletion_job).transpose()
    }

    async fn complete_deletion_job(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        retry_pg_transient(|| {
            self.complete_deletion_job_once(job_id, video_id, reclaimed_bytes, None, finished_at)
        })
        .await
    }

    async fn complete_deletion_job_fenced(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        expected_attempts: u32,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        retry_pg_transient(|| {
            self.complete_deletion_job_once(
                job_id,
                video_id,
                reclaimed_bytes,
                Some(expected_attempts),
                finished_at,
            )
        })
        .await
    }

    async fn fail_deletion_job(
        &self,
        job_id: &str,
        error: &str,
        next_retry_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'failed',
                 last_error = $1,
                 next_retry_at = $2,
                 updated_at = $3
             WHERE id = $4 AND status NOT IN ('completed', 'dead_letter')",
        )
        .bind(error)
        .bind(next_retry_at)
        .bind(updated_at)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn fail_deletion_job_fenced(
        &self,
        job_id: &str,
        expected_attempts: u32,
        error: &str,
        next_retry_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        let expected_i32 = u32_to_i32(expected_attempts, "expected_attempts")?;
        let updated = sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'failed',
                 last_error = $1,
                 next_retry_at = $2,
                 updated_at = $3
             WHERE id = $4 AND status = 'processing' AND attempts = $5",
        )
        .bind(error)
        .bind(next_retry_at)
        .bind(updated_at)
        .bind(job_id)
        .bind(expected_i32)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        if updated.rows_affected() != 1 {
            return Err(CoreError::Conflict(format!(
                "deletion job '{job_id}' attempt {expected_attempts} lease expired or state changed"
            )));
        }
        Ok(())
    }

    async fn dead_letter_deletion_job(
        &self,
        job_id: &str,
        error: &str,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'dead_letter',
                 last_error = $1,
                 updated_at = $2
             WHERE id = $3 AND status NOT IN ('completed', 'dead_letter')",
        )
        .bind(error)
        .bind(updated_at)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn dead_letter_deletion_job_fenced(
        &self,
        job_id: &str,
        expected_attempts: u32,
        error: &str,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        let expected_i32 = u32_to_i32(expected_attempts, "expected_attempts")?;
        let updated = sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'dead_letter',
                 last_error = $1,
                 updated_at = $2
             WHERE id = $3 AND status = 'processing' AND attempts = $4",
        )
        .bind(error)
        .bind(updated_at)
        .bind(job_id)
        .bind(expected_i32)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        if updated.rows_affected() != 1 {
            return Err(CoreError::Conflict(format!(
                "deletion job '{job_id}' attempt {expected_attempts} lease expired or state changed"
            )));
        }
        Ok(())
    }

    async fn list_active_upload_ids(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<String>> {
        sqlx::query_scalar(
            "SELECT u.id
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id
             WHERE u.completed = FALSE
               AND v.status = 'uploading'
               AND (
                   (u.expires_at IS NOT NULL AND u.expires_at > $1)
                   OR (u.expires_at IS NULL AND COALESCE(u.last_activity_at, u.updated_at) >= $2)
               )
             ORDER BY u.id ASC
             LIMIT $3",
        )
        .bind(now)
        .bind(cutoff)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)
    }

    async fn upsert_worker_heartbeat(&self, worker: &AdminWorkerRecord) -> CoreResult<()> {
        let active_jobs = i32::try_from(worker.active_jobs)
            .map_err(|_| CoreError::Validation("active_jobs overflow".to_string()))?;
        let max_jobs = i32::try_from(worker.max_concurrent_jobs)
            .map_err(|_| CoreError::Validation("max_concurrent_jobs overflow".to_string()))?;
        let free_bytes = u64_to_i64(worker.free_staging_bytes, "free_staging_bytes")?;
        let total_bytes = u64_to_i64(worker.total_staging_bytes, "total_staging_bytes")?;

        sqlx::query(
            "INSERT INTO worker_heartbeats (
                worker_id, hostname, server_mode, executor_kind, accel,
                active_jobs, max_concurrent_jobs, free_staging_bytes, total_staging_bytes,
                last_heartbeat_at, started_at, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $10)
            ON CONFLICT(worker_id) DO UPDATE SET
                hostname = EXCLUDED.hostname,
                server_mode = EXCLUDED.server_mode,
                executor_kind = EXCLUDED.executor_kind,
                accel = EXCLUDED.accel,
                active_jobs = EXCLUDED.active_jobs,
                max_concurrent_jobs = EXCLUDED.max_concurrent_jobs,
                free_staging_bytes = EXCLUDED.free_staging_bytes,
                total_staging_bytes = EXCLUDED.total_staging_bytes,
                last_heartbeat_at = EXCLUDED.last_heartbeat_at,
                updated_at = EXCLUDED.updated_at",
        )
        .bind(&worker.worker_id)
        .bind(&worker.hostname)
        .bind(&worker.server_mode)
        .bind(&worker.executor_kind)
        .bind(&worker.accel)
        .bind(active_jobs)
        .bind(max_jobs)
        .bind(free_bytes)
        .bind(total_bytes)
        .bind(worker.last_heartbeat_at)
        .bind(worker.started_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn list_active_workers(
        &self,
        now: DateTime<Utc>,
        stale_after_secs: i64,
        limit: u32,
    ) -> CoreResult<Vec<AdminWorkerRecord>> {
        let clamped_limit = i64::from(limit.clamp(1, 200));
        let rows = sqlx::query(
            "SELECT worker_id, hostname, server_mode, executor_kind, accel,
                    active_jobs, max_concurrent_jobs, free_staging_bytes, total_staging_bytes,
                    last_heartbeat_at, started_at
             FROM worker_heartbeats
             ORDER BY last_heartbeat_at DESC, worker_id ASC
             LIMIT $1",
        )
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let stale_threshold = stale_after_secs.max(1);
        rows.iter()
            .map(|row| pg_row_to_admin_worker_record(row, now, stale_threshold))
            .collect()
    }

    async fn append_execution_log(&self, entry: &ExecutionLogEntry) -> CoreResult<()> {
        let id = if entry.id.trim().is_empty() {
            new_id()
        } else {
            entry.id.clone()
        };
        let level = normalize_log_level(&entry.level);
        sqlx::query(
            "INSERT INTO execution_logs (
                id, occurred_at, level, component, target,
                video_id, job_id, upload_id, worker_id, stage, message, details_json
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        )
        .bind(&id)
        .bind(entry.occurred_at)
        .bind(&level)
        .bind(&entry.component)
        .bind(&entry.target)
        .bind(&entry.video_id)
        .bind(&entry.job_id)
        .bind(&entry.upload_id)
        .bind(&entry.worker_id)
        .bind(&entry.stage)
        .bind(&entry.message)
        .bind(&entry.details_json)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn list_execution_logs(
        &self,
        filter: &ExecutionLogFilter,
    ) -> CoreResult<Vec<ExecutionLogEntry>> {
        let limit = if filter.limit == 0 {
            100
        } else {
            i64::from(filter.limit.clamp(1, 500))
        };
        let level_filter = filter
            .level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(normalize_log_level);

        let rows = sqlx::query(
            "SELECT id, occurred_at, level, component, target,
                    video_id, job_id, upload_id, worker_id, stage, message, details_json
             FROM execution_logs
             WHERE ($1::text IS NULL OR video_id = $1)
               AND ($2::text IS NULL OR job_id = $2)
               AND ($3::text IS NULL OR upload_id = $3)
               AND ($4::text IS NULL OR worker_id = $4)
               AND ($5::text IS NULL OR level = $5)
             ORDER BY occurred_at DESC, id DESC
             LIMIT $6",
        )
        .bind(filter.video_id.as_deref().filter(|s| !s.trim().is_empty()))
        .bind(filter.job_id.as_deref().filter(|s| !s.trim().is_empty()))
        .bind(filter.upload_id.as_deref().filter(|s| !s.trim().is_empty()))
        .bind(filter.worker_id.as_deref().filter(|s| !s.trim().is_empty()))
        .bind(level_filter)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(pg_row_to_execution_log).collect()
    }

    async fn prune_execution_logs(&self, cutoff: DateTime<Utc>) -> CoreResult<u64> {
        let mut total_deleted = 0u64;
        loop {
            let res = sqlx::query(
                "WITH doomed AS (
                    SELECT id
                    FROM execution_logs
                    WHERE occurred_at < $1
                    LIMIT 5000
                    FOR UPDATE SKIP LOCKED
                 )
                 DELETE FROM execution_logs e
                 USING doomed
                 WHERE e.id = doomed.id",
            )
            .bind(cutoff)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;
            let affected = res.rows_affected();
            total_deleted = total_deleted.saturating_add(affected);
            if affected < 5000 {
                break;
            }
        }
        Ok(total_deleted)
    }

    async fn record_video_stage_timing(
        &self,
        video_id: &str,
        stage: &str,
        duration_ms: u64,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        let stage = validate_stage_key(stage)?;
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let existing: Option<String> =
            sqlx::query_scalar("SELECT stage_timings_json FROM videos WHERE id = $1 FOR UPDATE")
                .bind(video_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        if let Some(existing_json) = existing {
            let merged = merge_stage_timing_json(&existing_json, stage, duration_ms)?;
            sqlx::query("UPDATE videos SET stage_timings_json = $1, updated_at = $2 WHERE id = $3")
                .bind(&merged)
                .bind(updated_at)
                .bind(video_id)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn get_video_stage_timings(&self, video_id: &str) -> CoreResult<String> {
        let raw: Option<String> =
            sqlx::query_scalar("SELECT stage_timings_json FROM videos WHERE id = $1")
                .bind(video_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(map_sqlx_err)?;
        raw.ok_or_else(|| CoreError::NotFound(format!("video '{video_id}'")))
    }

    async fn update_upload_client_progress(
        &self,
        upload_id: &str,
        received_bytes: u64,
        progress_pct: u8,
        stage_detail: Option<&str>,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        let received_i64 = u64_to_i64(received_bytes, "received_bytes")?;
        let pct_i32 = i32::from(progress_pct.min(100));
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let updated = sqlx::query(
            "UPDATE upload_sessions
             SET received_bytes = LEAST(total_bytes, GREATEST(received_bytes, $1)),
                 last_activity_at = $2,
                 expires_at = $3,
                 updated_at = $2
             WHERE id = $4 AND completed = FALSE",
        )
        .bind(received_i64)
        .bind(now)
        .bind(expires_at)
        .bind(upload_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if updated.rows_affected() == 1 {
            sqlx::query(
                "UPDATE videos
                 SET progress_pct = GREATEST(COALESCE(progress_pct, 0), $1),
                     stage_detail = COALESCE($2, stage_detail),
                     updated_at = $3
                 WHERE id = (SELECT video_id FROM upload_sessions WHERE id = $4)
                   AND status = 'uploading'",
            )
            .bind(pct_i32)
            .bind(stage_detail)
            .bind(now)
            .bind(upload_id)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn list_admin_uploads(
        &self,
        status_filter: Option<&str>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> CoreResult<Vec<AdminUploadRecord>> {
        let clamped_limit = i64::from(limit.clamp(1, 200));
        let filter = normalize_admin_upload_status_filter(status_filter);
        let stale_cutoff = now - chrono::Duration::seconds(120);
        let expiry_cutoff = upload_expiry_cutoff(now);

        let rows = sqlx::query(
            "WITH page AS (
                SELECT
                    u.id AS upload_id,
                    u.video_id,
                    v.title,
                    v.original_filename,
                    COALESCE(u.tenant_id, v.tenant_id) AS tenant_id,
                    v.storage_location,
                    COALESCE(u.upload_strategy, 'direct_chunked') AS upload_strategy,
                    u.multipart_upload_id,
                    u.received_bytes,
                    u.total_bytes,
                    u.completed,
                    COALESCE(v.progress_pct, 0) AS progress_pct,
                    u.last_activity_at,
                    u.expires_at,
                    u.created_at,
                    u.updated_at
                FROM upload_sessions u
                INNER JOIN videos v ON v.id = u.video_id
                WHERE v.status != 'deleted'
                  AND (
                       $1::text IS NULL
                    OR ($1 = 'completed' AND u.completed = TRUE)
                    OR ($1 = 'expired' AND u.completed = FALSE AND (
                         (u.expires_at IS NOT NULL AND u.expires_at <= $3)
                         OR (u.expires_at IS NULL AND COALESCE(u.last_activity_at, u.updated_at) <= $5)
                       ))
                    OR ($1 = 'stalled' AND u.completed = FALSE AND NOT (
                         (u.expires_at IS NOT NULL AND u.expires_at <= $3)
                         OR (u.expires_at IS NULL AND COALESCE(u.last_activity_at, u.updated_at) <= $5)
                       ) AND COALESCE(u.last_activity_at, u.updated_at) <= $4)
                    OR ($1 = 'active' AND u.completed = FALSE AND NOT (
                         (u.expires_at IS NOT NULL AND u.expires_at <= $3)
                         OR (u.expires_at IS NULL AND COALESCE(u.last_activity_at, u.updated_at) <= $5)
                       ) AND COALESCE(u.last_activity_at, u.updated_at) > $4)
                  )
                ORDER BY u.updated_at DESC, u.id DESC
                LIMIT $2
             ),
             part_counts AS (
                SELECT p.upload_id, COUNT(*)::BIGINT AS parts_completed
                FROM upload_parts p
                WHERE p.upload_id IN (SELECT upload_id FROM page)
                GROUP BY p.upload_id
             )
             SELECT
                page.upload_id,
                page.video_id,
                page.title,
                page.original_filename,
                page.tenant_id,
                page.storage_location,
                page.upload_strategy,
                page.multipart_upload_id,
                page.received_bytes,
                page.total_bytes,
                COALESCE(pc.parts_completed, 0)::BIGINT AS parts_completed,
                page.completed,
                page.progress_pct,
                page.last_activity_at,
                page.expires_at,
                page.created_at,
                page.updated_at
             FROM page
             LEFT JOIN part_counts pc ON pc.upload_id = page.upload_id
             ORDER BY page.updated_at DESC, page.upload_id DESC",
        )
        .bind(filter)
        .bind(clamped_limit)
        .bind(now)
        .bind(stale_cutoff)
        .bind(expiry_cutoff)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter()
            .map(|row| pg_row_to_admin_upload_record(row, now))
            .collect()
    }

    async fn list_admin_videos(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AdminVideoRecord>> {
        let clamped_limit = i64::from(limit.clamp(1, 200));
        let normalized_filter = status_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        let rows = sqlx::query(
            "SELECT
                id, title, original_filename, tenant_id, status,
                COALESCE(progress_pct, 0) AS progress_pct,
                stage_detail, storage_location, encryption_mode,
                duration_secs, source_width, source_height,
                dash_manifest_key, error_message,
                COALESCE(stage_timings_json, '{}') AS stage_timings_json,
                created_at, updated_at
             FROM videos
             WHERE (($1::text IS NULL AND status != 'deleted') OR ($1::text IS NOT NULL AND status = $1))
             ORDER BY created_at DESC, id DESC
             LIMIT $2",
        )
        .bind(normalized_filter)
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(pg_row_to_admin_video_record).collect()
    }

    async fn list_admin_deletions(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<DeletionJobRecord>> {
        let clamped_limit = i64::from(limit.clamp(1, 200));
        let filter = status_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        let rows = sqlx::query(
            "SELECT id, video_id, tenant_id, storage_location, upload_id, multipart_upload_id,
                    status, attempts, next_retry_at, last_error, reclaimed_bytes, created_at, updated_at
             FROM deletion_jobs
             WHERE ($1::text IS NULL OR status = $1)
             ORDER BY updated_at DESC, id DESC
             LIMIT $2",
        )
        .bind(filter)
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(pg_row_to_deletion_job).collect()
    }

    async fn retry_admin_deletion(
        &self,
        deletion_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<DeletionJobRecord> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM deletion_jobs WHERE id = $1 FOR UPDATE")
                .bind(deletion_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        let Some(cur_status) = status else {
            return Err(CoreError::NotFound(format!("deletion '{deletion_id}'")));
        };
        if cur_status != "failed" && cur_status != "dead_letter" {
            return Err(CoreError::Conflict(format!(
                "deletion '{deletion_id}' is '{cur_status}' and cannot be retried"
            )));
        }

        let row = sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'pending',
                 attempts = 0,
                 next_retry_at = $1,
                 last_error = NULL,
                 updated_at = $1
             WHERE id = $2
             RETURNING id, video_id, tenant_id, storage_location, upload_id, multipart_upload_id,
                       status, attempts, next_retry_at, last_error, reclaimed_bytes, created_at, updated_at",
        )
        .bind(now)
        .bind(deletion_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        tx.commit().await.map_err(map_sqlx_err)?;
        pg_row_to_deletion_job(&row)
    }

    async fn list_admin_outbox(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        let clamped_limit = i64::from(limit.clamp(1, 200));
        let filter = status_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| match s.to_ascii_lowercase().as_str() {
                "failed" => "dead_letter".to_string(),
                other => other.to_string(),
            });
        let rows = sqlx::query(
            "SELECT id, video_id, event_type, target_url, payload_json, status,
                    attempts, max_attempts, next_attempt_at, lease_token, last_error,
                    created_at, updated_at
             FROM webhook_outbox
             WHERE ($1::text IS NULL OR status = $1)
             ORDER BY created_at DESC, id DESC
             LIMIT $2",
        )
        .bind(filter)
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_webhook_outbox).collect()
    }

    async fn replay_admin_outbox(
        &self,
        outbox_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<WebhookOutboxEntry> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = $1 FOR UPDATE")
                .bind(outbox_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        let Some(cur_status) = status else {
            return Err(CoreError::NotFound(format!("outbox '{outbox_id}'")));
        };
        if cur_status != "dead_letter" && cur_status != "delivered" {
            return Err(CoreError::Conflict(format!(
                "outbox '{outbox_id}' is '{cur_status}' and cannot be replayed"
            )));
        }

        let row = sqlx::query(
            "UPDATE webhook_outbox
             SET status = 'pending',
                 attempts = 0,
                 next_attempt_at = $1,
                 lease_token = NULL,
                 last_error = NULL,
                 updated_at = $1
             WHERE id = $2
             RETURNING id, video_id, event_type, target_url, payload_json, status,
                       attempts, max_attempts, next_attempt_at, lease_token, last_error,
                       created_at, updated_at",
        )
        .bind(now)
        .bind(outbox_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        tx.commit().await.map_err(map_sqlx_err)?;
        row_to_webhook_outbox(&row)
    }

    async fn force_fail_exhausted_video(
        &self,
        video_id: &str,
        error_message: &str,
        updated_at: DateTime<Utc>,
        outbox: Option<&WebhookOutboxEntry>,
    ) -> CoreResult<()> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let updated = sqlx::query(
            "UPDATE videos
             SET status = 'failed',
                 error_message = $1,
                 stage_detail = 'dead_letter_lease_expired',
                 updated_at = $2
             WHERE id = $3 AND status NOT IN ('deleted', 'deleting', 'ready')",
        )
        .bind(error_message)
        .bind(updated_at)
        .bind(video_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if updated.rows_affected() == 1 {
            if let Some(entry) = outbox {
                let exists: Option<i32> = sqlx::query_scalar(
                    "SELECT 1 FROM webhook_outbox
                     WHERE video_id = $1 AND event_type = $2
                     LIMIT 1",
                )
                .bind(&entry.video_id)
                .bind(&entry.event_type)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
                if exists.is_none() {
                    insert_webhook_outbox_pg(&mut tx, entry).await?;
                }
            }
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn try_acquire_maintenance_leader(
        &self,
        lock_key: i64,
    ) -> CoreResult<Option<Box<dyn MaintenanceLockGuard>>> {
        let now = Utc::now();
        let expires_at = now + chrono::Duration::seconds(MAINTENANCE_LEASE_SECS);
        let holder_id = new_id();
        let res = sqlx::query(
            "INSERT INTO maintenance_leases (lock_key, holder_id, lease_expires_at, updated_at)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (lock_key) DO UPDATE SET
                 holder_id = EXCLUDED.holder_id,
                 lease_expires_at = EXCLUDED.lease_expires_at,
                 updated_at = EXCLUDED.updated_at
             WHERE maintenance_leases.lease_expires_at <= $4",
        )
        .bind(lock_key)
        .bind(&holder_id)
        .bind(expires_at)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        if res.rows_affected() == 1 {
            Ok(Some(Box::new(PgMaintenanceLock {
                pool: self.pool.clone(),
                lock_key,
                holder_id,
            })))
        } else {
            Ok(None)
        }
    }

    async fn get_tenant_quota(&self, tenant_id: &str) -> CoreResult<Option<TenantQuotaPolicy>> {
        let tid = validate_tenant_quota_id(tenant_id)?;
        let mut conn = self.pool.acquire().await.map_err(map_sqlx_err)?;
        get_tenant_quota_pg_tx(&mut conn, &tid).await
    }

    async fn list_tenant_quotas(&self) -> CoreResult<Vec<TenantQuotaPolicy>> {
        let rows = sqlx::query(
            "SELECT tenant_id, max_storage_bytes, max_concurrent_uploads, max_active_jobs,
                    max_video_duration_secs, max_source_pixels, updated_at
             FROM tenant_quotas
             ORDER BY tenant_id ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_tenant_quota_pg).collect()
    }

    async fn upsert_tenant_quota(
        &self,
        policy: &TenantQuotaPolicy,
    ) -> CoreResult<TenantQuotaPolicy> {
        let tid = validate_tenant_quota_id(&policy.tenant_id)?;
        let max_storage = policy
            .max_storage_bytes
            .map(|v| u64_to_i64(v, "max_storage_bytes"))
            .transpose()?;
        let max_uploads = policy
            .max_concurrent_uploads
            .map(|v| u32_to_i32(v, "max_concurrent_uploads"))
            .transpose()?;
        let max_jobs = policy
            .max_active_jobs
            .map(|v| u32_to_i32(v, "max_active_jobs"))
            .transpose()?;
        let max_duration = policy
            .max_video_duration_secs
            .map(|v| u64_to_i64(v, "max_video_duration_secs"))
            .transpose()?;
        let max_pixels = policy
            .max_source_pixels
            .map(|v| u64_to_i64(v, "max_source_pixels"))
            .transpose()?;

        sqlx::query(
            "INSERT INTO tenant_quotas (
                tenant_id, max_storage_bytes, max_concurrent_uploads, max_active_jobs,
                max_video_duration_secs, max_source_pixels, updated_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (tenant_id) DO UPDATE SET
                max_storage_bytes = EXCLUDED.max_storage_bytes,
                max_concurrent_uploads = EXCLUDED.max_concurrent_uploads,
                max_active_jobs = EXCLUDED.max_active_jobs,
                max_video_duration_secs = EXCLUDED.max_video_duration_secs,
                max_source_pixels = EXCLUDED.max_source_pixels,
                updated_at = EXCLUDED.updated_at",
        )
        .bind(&tid)
        .bind(max_storage)
        .bind(max_uploads)
        .bind(max_jobs)
        .bind(max_duration)
        .bind(max_pixels)
        .bind(policy.updated_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        Ok(TenantQuotaPolicy {
            tenant_id: tid,
            max_storage_bytes: policy.max_storage_bytes,
            max_concurrent_uploads: policy.max_concurrent_uploads,
            max_active_jobs: policy.max_active_jobs,
            max_video_duration_secs: policy.max_video_duration_secs,
            max_source_pixels: policy.max_source_pixels,
            updated_at: policy.updated_at,
        })
    }

    async fn delete_tenant_quota(&self, tenant_id: &str) -> CoreResult<bool> {
        let tid = validate_tenant_quota_id(tenant_id)?;
        let res = sqlx::query("DELETE FROM tenant_quotas WHERE tenant_id = $1")
            .bind(&tid)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn get_tenant_usage(&self, tenant_id: &str) -> CoreResult<TenantUsageSummary> {
        let tid = validate_tenant_quota_id(tenant_id)?;
        let mut conn = self.pool.acquire().await.map_err(map_sqlx_err)?;
        let scoped = (tid != "*").then_some(tid.as_str());
        get_tenant_usage_pg_tx(&mut conn, scoped, Utc::now()).await
    }

    async fn check_and_reserve_tenant_quota(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: Option<&IdempotencyRecord>,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        validate_create_video_inputs(asset, upload)?;
        retry_pg_transient(|| self.check_and_reserve_tenant_quota_once(asset, upload, idempotency))
            .await
    }

    async fn reconcile_tenant_usage_counters(&self, now: DateTime<Utc>) -> CoreResult<()> {
        let mut tenants: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT tid FROM (
                SELECT tenant_id AS tid FROM tenant_usage_counters
                UNION
                SELECT COALESCE(NULLIF(BTRIM(tenant_id), ''), '*') AS tid
                FROM videos
                WHERE status NOT IN ('deleting', 'deleted')
             ) sub
             ORDER BY tid ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        if !tenants.iter().any(|t| t == "*") {
            tenants.insert(0, "*".to_string());
        }

        for batch in tenants.chunks(25) {
            retry_pg_transient(|| self.reconcile_tenant_usage_batch_once(batch, now)).await?;
        }
        Ok(())
    }

    async fn finalize_leased_video_artifacts(
        &self,
        input: &FinalizeVideoCompletion<'_>,
    ) -> CoreResult<()> {
        if !input.duration_secs.is_finite() || input.duration_secs < 0.0 {
            return Err(CoreError::Validation(format!(
                "invalid duration_secs '{}'",
                input.duration_secs
            )));
        }
        for rendition in input.renditions {
            if rendition.video_id != input.video_id {
                return Err(CoreError::Validation(format!(
                    "rendition '{}' belongs to video '{}', expected '{}'",
                    rendition.id, rendition.video_id, input.video_id
                )));
            }
        }
        for stage in input.stage_timings_ms.keys() {
            let trimmed = stage.trim();
            if !trimmed.is_empty() {
                let _ = validate_stage_key(trimmed)?;
            }
        }
        retry_pg_transient(|| self.finalize_leased_video_artifacts_once(input)).await
    }
}

impl PostgresMetadataStore {
    async fn reconcile_tenant_usage_batch_once(
        &self,
        tenants: &[String],
        now: DateTime<Utc>,
    ) -> CoreResult<()> {
        if tenants.is_empty() {
            return Ok(());
        }
        let mut tx = self.begin_tx().await?;
        sqlx::query(
            "INSERT INTO tenant_usage_counters (tenant_id, used_storage_bytes, updated_at)
             SELECT tid, 0, $2
             FROM UNNEST($1::text[]) AS tid
             ON CONFLICT (tenant_id) DO NOTHING",
        )
        .bind(tenants)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let _locked: Vec<String> = sqlx::query_scalar(
            "SELECT tenant_id
             FROM tenant_usage_counters
             WHERE tenant_id = ANY($1)
             ORDER BY tenant_id
             FOR UPDATE",
        )
        .bind(tenants)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        sqlx::query(
            "WITH batch_tenants AS (
                SELECT UNNEST($1::text[]) AS tenant_id
             ),
             target_videos AS (
                SELECT
                    v.id,
                    CASE
                        WHEN v.tenant_id IS NULL OR BTRIM(v.tenant_id) = '' THEN '*'
                        ELSE v.tenant_id
                    END AS scoped_tenant
                FROM videos v
                WHERE v.status NOT IN ('deleting', 'deleted')
                  AND (
                      ('*' = ANY($1) AND (v.tenant_id IS NULL OR BTRIM(v.tenant_id) = ''))
                      OR v.tenant_id = ANY($1)
                  )
             ),
             latest_uploads AS (
                SELECT DISTINCT ON (u.video_id)
                    tv.scoped_tenant,
                    GREATEST(COALESCE(u.total_bytes, 0), COALESCE(u.received_bytes, 0))::BIGINT AS upload_bytes
                FROM upload_sessions u
                INNER JOIN target_videos tv ON tv.id = u.video_id
                ORDER BY u.video_id, u.created_at DESC
             ),
             rendition_totals AS (
                SELECT
                    tv.scoped_tenant,
                    SUM(COALESCE(r.size_bytes, 0))::BIGINT AS rendition_bytes
                FROM renditions r
                INNER JOIN target_videos tv ON tv.id = r.video_id
                GROUP BY tv.scoped_tenant
             ),
             upload_by_tenant AS (
                SELECT scoped_tenant, COALESCE(SUM(upload_bytes), 0)::BIGINT AS total_bytes
                FROM latest_uploads
                GROUP BY scoped_tenant
             ),
             reconciled AS (
                SELECT
                    bt.tenant_id,
                    (COALESCE(ut.total_bytes, 0) + COALESCE(rt.rendition_bytes, 0))::BIGINT AS used_bytes
                FROM batch_tenants bt
                LEFT JOIN upload_by_tenant ut ON ut.scoped_tenant = bt.tenant_id
                LEFT JOIN rendition_totals rt ON rt.scoped_tenant = bt.tenant_id
             )
             UPDATE tenant_usage_counters c
             SET used_storage_bytes = rec.used_bytes,
                 updated_at = $2
             FROM reconciled rec
             WHERE c.tenant_id = rec.tenant_id",
        )
        .bind(tenants)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn finalize_leased_video_artifacts_once(
        &self,
        input: &FinalizeVideoCompletion<'_>,
    ) -> CoreResult<()> {
        let hls_master_key = StorageKeys::cmaf_master_hls(input.video_id)?;
        let dash_manifest_key = if input.has_dash {
            Some(StorageKeys::cmaf_manifest_dash(input.video_id)?)
        } else {
            None
        };
        let poster_key = StorageKeys::poster_thumbnail(input.video_id)?;
        let width_i32 = u32_to_i32(input.source_width, "source_width")?;
        let height_i32 = u32_to_i32(input.source_height, "source_height")?;
        let enc_trimmed = input.encryption_mode.trim().to_ascii_lowercase();
        let mode_val = if enc_trimmed.is_empty() {
            "none".to_string()
        } else {
            enc_trimmed
        };
        let now = Utc::now();

        let mut tx = self.begin_tx().await?;
        let v_meta = sqlx::query("SELECT tenant_id FROM videos WHERE id = $1")
            .bind(input.video_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?
            .ok_or_else(|| CoreError::NotFound(format!("video '{}'", input.video_id)))?;
        let tenant_id_hint: Option<String> = v_meta.try_get("tenant_id").map_err(map_sqlx_err)?;
        if !input.renditions.is_empty() {
            let scoped = tenant_id_hint
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            adjust_tenant_storage_pg_tx(&mut tx, scoped, 0, None, now).await?;
        }

        let vrow =
            sqlx::query("SELECT status, stage_timings_json FROM videos WHERE id = $1 FOR UPDATE")
                .bind(input.video_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?
                .ok_or_else(|| CoreError::NotFound(format!("video '{}'", input.video_id)))?;

        let job_row = sqlx::query(
            "SELECT status, claimed_by, attempts, dispatch_generation FROM jobs WHERE id = $1 FOR UPDATE",
        )
        .bind(input.job_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("job '{}'", input.job_id)))?;
        let job_status: String = job_row.try_get("status").map_err(map_sqlx_err)?;
        let claimed_by: Option<String> = job_row.try_get("claimed_by").map_err(map_sqlx_err)?;
        let attempts: i32 = job_row.try_get("attempts").map_err(map_sqlx_err)?;
        let dispatch_generation: i32 = job_row
            .try_get("dispatch_generation")
            .map_err(map_sqlx_err)?;
        let generation_mismatch = input
            .expected_dispatch_generation
            .is_some_and(|exp| dispatch_generation != i32::try_from(exp).unwrap_or(i32::MAX));
        if !(job_status.eq_ignore_ascii_case("leased")
            || job_status.eq_ignore_ascii_case("running"))
            || claimed_by.as_deref().map(str::trim) != Some(input.worker_id)
            || attempts != input.attempt
            || generation_mismatch
        {
            return Err(CoreError::Conflict(format!(
                "stale job lease for '{}': status='{}', claimed_by={claimed_by:?}, attempt={attempts}, dispatch_generation={dispatch_generation}",
                input.job_id, job_status
            )));
        }

        let vstatus_str: String = vrow.try_get("status").map_err(map_sqlx_err)?;
        let current = VideoStatus::from_str(&vstatus_str)?;
        current.transition_to(VideoStatus::Ready)?;
        let mut merged_timings: String =
            vrow.try_get("stage_timings_json").map_err(map_sqlx_err)?;
        for (stage, elapsed_ms) in input.stage_timings_ms {
            let trimmed = stage.trim();
            if !trimmed.is_empty() {
                let valid = validate_stage_key(trimmed)?;
                merged_timings = merge_stage_timing_json(&merged_timings, valid, *elapsed_ms)?;
            }
        }

        if !input.renditions.is_empty() {
            let old_rend_bytes: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(COALESCE(size_bytes, 0)), 0)::BIGINT FROM renditions WHERE video_id = $1",
            )
            .bind(input.video_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
            let new_rend_bytes: i64 = input
                .renditions
                .iter()
                .filter_map(|r| r.size_bytes)
                .filter_map(|b| i64::try_from(b).ok())
                .fold(0i64, i64::saturating_add);
            let delta = new_rend_bytes.saturating_sub(old_rend_bytes);
            if delta != 0 {
                let scoped = tenant_id_hint
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                adjust_tenant_storage_pg_tx(&mut tx, scoped, delta, None, now).await?;
            }

            sqlx::query("DELETE FROM renditions WHERE video_id = $1")
                .bind(input.video_id)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;

            for rendition in input.renditions {
                let size_bytes = rendition
                    .size_bytes
                    .map(|bytes| u64_to_i64(bytes, "size_bytes"))
                    .transpose()?;
                let r_width = u32_to_i32(rendition.width, "width")?;
                let r_height = u32_to_i32(rendition.height, "height")?;
                let bitrate_kbps = u32_to_i32(rendition.bitrate_kbps, "bitrate_kbps")?;
                let audio_kbps = rendition
                    .audio_kbps
                    .map(|v| u32_to_i32(v, "audio_kbps"))
                    .transpose()?;
                sqlx::query(
                    "INSERT INTO renditions (
                        id, video_id, profile_name, codec, audio_codec, width, height,
                        bitrate_kbps, audio_kbps, playlist_key, size_bytes, created_at
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
                )
                .bind(&rendition.id)
                .bind(&rendition.video_id)
                .bind(&rendition.profile_name)
                .bind(rendition.codec.as_str())
                .bind(rendition.audio_codec.map(|c| c.as_str()))
                .bind(r_width)
                .bind(r_height)
                .bind(bitrate_kbps)
                .bind(audio_kbps)
                .bind(&rendition.playlist_key)
                .bind(size_bytes)
                .bind(rendition.created_at)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
            }
        }

        sqlx::query(
            "UPDATE videos
             SET duration_secs = $1,
                 source_width = $2,
                 source_height = $3,
                 has_dash = $4,
                 hls_master_key = $5,
                 dash_manifest_key = $6,
                 poster_key = $7,
                 encryption_mode = $8,
                 storyboard_key = CASE WHEN $9 THEN $10 ELSE storyboard_key END,
                 stage_timings_json = $11,
                 status = 'ready',
                 progress_pct = 100,
                 stage_detail = 'ready',
                 error_message = NULL,
                 updated_at = $12
             WHERE id = $13",
        )
        .bind(input.duration_secs)
        .bind(width_i32)
        .bind(height_i32)
        .bind(input.has_dash)
        .bind(&hls_master_key)
        .bind(&dash_manifest_key)
        .bind(&poster_key)
        .bind(&mode_val)
        .bind(input.storyboard_vtt_key.is_some())
        .bind(input.storyboard_vtt_key)
        .bind(&merged_timings)
        .bind(now)
        .bind(input.video_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if let Some(entry) = input.outbox_entry {
            insert_webhook_outbox_tx(&mut tx, entry).await?;
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }
}

impl PostgresMetadataStore {
    async fn complete_deletion_job_once(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        expected_attempts: Option<u32>,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        let mut tx = self.begin_tx().await?;
        let reclaimed_i64 = u64_to_i64(reclaimed_bytes, "reclaimed_bytes")?;
        let expected_i32 = expected_attempts
            .map(|att| u32_to_i32(att, "expected_attempts"))
            .transpose()?;

        // Lock parent `videos` row BEFORE `deletion_jobs` to maintain canonical `videos -> child` lock order.
        let _ = sqlx::query_scalar::<_, String>("SELECT id FROM videos WHERE id = $1 FOR UPDATE")
            .bind(video_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

        let rows_affected = if let Some(expected_attempt_i32) = expected_i32 {
            let updated = sqlx::query(
                "UPDATE deletion_jobs
                 SET status = 'completed',
                     reclaimed_bytes = $1,
                     last_error = NULL,
                     updated_at = $2
                 WHERE id = $3 AND status = 'processing' AND attempts = $4",
            )
            .bind(reclaimed_i64)
            .bind(finished_at)
            .bind(job_id)
            .bind(expected_attempt_i32)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
            if updated.rows_affected() != 1 {
                return Err(CoreError::Conflict(format!(
                    "deletion job '{job_id}' attempt {} lease expired or state changed",
                    expected_attempts.unwrap_or_default()
                )));
            }
            1
        } else {
            sqlx::query(
                "UPDATE deletion_jobs
                 SET status = 'completed',
                     reclaimed_bytes = $1,
                     last_error = NULL,
                     updated_at = $2
                 WHERE id = $3 AND status NOT IN ('completed', 'dead_letter')",
            )
            .bind(reclaimed_i64)
            .bind(finished_at)
            .bind(job_id)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?
            .rows_affected()
        };

        if rows_affected == 1 {
            sqlx::query(
                "UPDATE videos
                 SET status = 'deleted',
                     updated_at = $1
                 WHERE id = $2",
            )
            .bind(finished_at)
            .bind(video_id)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        }

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn retry_admin_job_once(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let _ = sqlx::query_scalar::<_, String>(
            "SELECT id FROM videos WHERE id = (SELECT video_id FROM jobs WHERE id = $1) FOR UPDATE",
        )
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        let row = sqlx::query(
            "SELECT
                j.id AS job_id,
                j.video_id,
                j.status,
                j.claimed_by,
                j.max_attempts,
                j.job_kind,
                j.parent_job_id,
                j.chunk_index,
                j.created_at,
                v.status AS video_status
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE j.id = $1
             FOR UPDATE OF j",
        )
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("job '{job_id}'")))?;

        let video_id: String = row.try_get("video_id").map_err(map_sqlx_err)?;
        let job_status: String = row.try_get("status").map_err(map_sqlx_err)?;
        let claimed_by: Option<String> = row.try_get("claimed_by").map_err(map_sqlx_err)?;
        let video_status: String = row.try_get("video_status").map_err(map_sqlx_err)?;
        validate_admin_job_retry_preconditions(
            job_id,
            &job_status,
            claimed_by.as_deref(),
            &video_id,
            &video_status,
        )?;

        let new_dispatch_gen: i32 = sqlx::query_scalar(
            "UPDATE jobs
             SET status = 'pending',
                 attempts = 0,
                 claimed_by = NULL,
                 lease_expires_at = NULL,
                 next_run_at = $1,
                 last_error = NULL,
                 dispatch_generation = dispatch_generation + 1,
                 updated_at = $1
             WHERE id = $2
               AND (
                   status IN ('dead', 'failed', 'cancelled')
                   OR (status IN ('pending', 'queued') AND (claimed_by IS NULL OR BTRIM(claimed_by) = ''))
               )
             RETURNING dispatch_generation",
        )
        .bind(now)
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| {
            CoreError::Conflict(format!(
                "job '{job_id}' state changed concurrently during retry"
            ))
        })?;

        sqlx::query(
            "UPDATE videos
             SET status = 'processing',
                 stage_detail = 'queued_for_retry',
                 progress_pct = 0,
                 error_message = NULL,
                 updated_at = $1
             WHERE id = $2 AND status NOT IN ('deleted', 'deleting', 'ready')",
        )
        .bind(now)
        .bind(&video_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        sqlx::query("SELECT pg_notify('job_enqueued', $1)")
            .bind(job_id)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;

        let max_attempts_raw: i32 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
        let job_kind: String = row.try_get("job_kind").map_err(map_sqlx_err)?;
        let parent_job_id: Option<String> = row.try_get("parent_job_id").map_err(map_sqlx_err)?;
        let chunk_index_raw: Option<i32> = row.try_get("chunk_index").map_err(map_sqlx_err)?;
        let chunk_index = chunk_index_raw
            .map(|v| i32_to_u32(v, "chunk_index"))
            .transpose()?;
        let created_at: DateTime<Utc> = row.try_get("created_at").map_err(map_sqlx_err)?;

        Ok(AdminJobRecord {
            job_id: job_id.to_string(),
            video_id,
            status: "queued".to_string(),
            attempt: 0,
            max_attempts: i32_to_u32(max_attempts_raw, "max_attempts")?,
            claimed_by: None,
            lease_expires_at: None,
            last_error: None,
            stage_detail: Some("queued_for_retry".to_string()),
            progress_pct: 0,
            created_at,
            updated_at: now,
            is_lease_expired: false,
            job_kind,
            parent_job_id,
            chunk_index,
            dispatch_generation: i32_to_u32(new_dispatch_gen, "dispatch_generation")?,
        })
    }

    async fn cancel_admin_job_once(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;
        let _ = sqlx::query_scalar::<_, String>(
            "SELECT id FROM videos WHERE id = (SELECT video_id FROM jobs WHERE id = $1) FOR UPDATE",
        )
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        let row = sqlx::query(
            "SELECT
                j.id AS job_id,
                j.video_id,
                j.status,
                j.attempts,
                j.max_attempts,
                j.claimed_by,
                j.last_error,
                j.job_kind,
                j.parent_job_id,
                j.chunk_index,
                j.dispatch_generation,
                j.created_at,
                v.status AS video_status,
                v.stage_detail,
                COALESCE(v.progress_pct, 0) AS progress_pct
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE j.id = $1
             FOR UPDATE OF j",
        )
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("job '{job_id}'")))?;

        let video_id: String = row.try_get("video_id").map_err(map_sqlx_err)?;
        let job_status: String = row.try_get("status").map_err(map_sqlx_err)?;
        validate_admin_job_cancel_preconditions(job_id, &job_status)?;

        let updated_job = sqlx::query(
            "UPDATE jobs
             SET status = 'cancelled',
                 lease_expires_at = NULL,
                 last_error = COALESCE(last_error, 'cancelled by admin'),
                 updated_at = $1
             WHERE id = $2 AND status IN ('pending', 'queued', 'leased', 'running')",
        )
        .bind(now)
        .bind(job_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if updated_job.rows_affected() != 1 {
            return Err(CoreError::Conflict(format!(
                "job '{job_id}' state changed concurrently during cancel"
            )));
        }

        let video_status: String = row.try_get("video_status").map_err(map_sqlx_err)?;
        let mut stage_detail: Option<String> = row.try_get("stage_detail").map_err(map_sqlx_err)?;
        if matches!(video_status.as_str(), "queued" | "processing") {
            sqlx::query(
                "UPDATE videos
                 SET status = 'failed',
                     stage_detail = 'cancelled',
                     error_message = 'job cancelled by admin',
                     updated_at = $1
                 WHERE id = $2 AND status IN ('queued', 'processing')",
            )
            .bind(now)
            .bind(&video_id)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
            stage_detail = Some("cancelled".to_string());
        }

        tx.commit().await.map_err(map_sqlx_err)?;

        let attempts_raw: i32 = row.try_get("attempts").map_err(map_sqlx_err)?;
        let max_attempts_raw: i32 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
        let claimed_by: Option<String> = row.try_get("claimed_by").map_err(map_sqlx_err)?;
        let progress_raw: i32 = row.try_get("progress_pct").map_err(map_sqlx_err)?;
        let existing_error: Option<String> = row.try_get("last_error").map_err(map_sqlx_err)?;
        let job_kind: String = row.try_get("job_kind").map_err(map_sqlx_err)?;
        let parent_job_id: Option<String> = row.try_get("parent_job_id").map_err(map_sqlx_err)?;
        let chunk_index_raw: Option<i32> = row.try_get("chunk_index").map_err(map_sqlx_err)?;
        let chunk_index = chunk_index_raw
            .map(|v| i32_to_u32(v, "chunk_index"))
            .transpose()?;
        let dispatch_gen_raw: i32 = row.try_get("dispatch_generation").map_err(map_sqlx_err)?;
        let created_at: DateTime<Utc> = row.try_get("created_at").map_err(map_sqlx_err)?;

        Ok(AdminJobRecord {
            job_id: job_id.to_string(),
            video_id,
            status: "cancelled".to_string(),
            attempt: i32_to_u32(attempts_raw, "attempts")?,
            max_attempts: i32_to_u32(max_attempts_raw, "max_attempts")?,
            claimed_by,
            lease_expires_at: None,
            last_error: existing_error.or_else(|| Some("cancelled by admin".to_string())),
            stage_detail,
            progress_pct: i32_to_u8(progress_raw, "progress_pct")?,
            created_at,
            updated_at: now,
            is_lease_expired: false,
            job_kind,
            parent_job_id,
            chunk_index,
            dispatch_generation: i32_to_u32(dispatch_gen_raw, "dispatch_generation")?,
        })
    }

    async fn save_renditions_once(
        &self,
        video_id: &str,
        renditions: &[Rendition],
    ) -> CoreResult<()> {
        let mut tx = self.begin_tx().await?;
        let now = Utc::now();
        let initial_tenant: Option<Option<String>> =
            sqlx::query_scalar("SELECT tenant_id FROM videos WHERE id = $1")
                .bind(video_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        let Some(initial_tenant) = initial_tenant else {
            return Err(CoreError::NotFound(format!("video '{video_id}'")));
        };
        let scoped_initial = initial_tenant
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        // Lock tenant_usage_counters BEFORE videos FOR UPDATE to prevent AB-BA deadlocks.
        adjust_tenant_storage_pg_tx(&mut tx, scoped_initial, 0, None, now).await?;

        let vrow = sqlx::query("SELECT tenant_id, status FROM videos WHERE id = $1 FOR UPDATE")
            .bind(video_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?
            .ok_or_else(|| CoreError::NotFound(format!("video '{video_id}'")))?;

        let tenant_id: Option<String> = vrow.try_get("tenant_id").map_err(map_sqlx_err)?;
        let status: String = vrow.try_get("status").map_err(map_sqlx_err)?;
        if matches!(status.as_str(), "deleting" | "deleted") {
            return Err(CoreError::Conflict(format!(
                "video '{video_id}' is '{status}'; cannot save renditions"
            )));
        }
        let old_rend_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(COALESCE(size_bytes, 0)), 0)::BIGINT FROM renditions WHERE video_id = $1",
        )
        .bind(video_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        let new_rend_bytes: i64 = renditions
            .iter()
            .filter_map(|r| r.size_bytes)
            .filter_map(|b| i64::try_from(b).ok())
            .fold(0i64, i64::saturating_add);
        let delta = new_rend_bytes.saturating_sub(old_rend_bytes);
        if delta != 0 {
            let scoped = tenant_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            adjust_tenant_storage_pg_tx(&mut tx, scoped, delta, None, now).await?;
        }

        sqlx::query("DELETE FROM renditions WHERE video_id = $1")
            .bind(video_id)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

        for rendition in renditions {
            let size_bytes = rendition
                .size_bytes
                .map(|bytes| u64_to_i64(bytes, "size_bytes"))
                .transpose()?;
            let width = u32_to_i32(rendition.width, "width")?;
            let height = u32_to_i32(rendition.height, "height")?;
            let bitrate_kbps = u32_to_i32(rendition.bitrate_kbps, "bitrate_kbps")?;
            let audio_kbps = rendition
                .audio_kbps
                .map(|v| u32_to_i32(v, "audio_kbps"))
                .transpose()?;

            sqlx::query(
                "INSERT INTO renditions (
                    id, video_id, profile_name, codec, audio_codec, width, height,
                    bitrate_kbps, audio_kbps, playlist_key, size_bytes, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            )
            .bind(&rendition.id)
            .bind(&rendition.video_id)
            .bind(&rendition.profile_name)
            .bind(rendition.codec.as_str())
            .bind(rendition.audio_codec.map(|c| c.as_str()))
            .bind(width)
            .bind(height)
            .bind(bitrate_kbps)
            .bind(audio_kbps)
            .bind(&rendition.playlist_key)
            .bind(size_bytes)
            .bind(rendition.created_at)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        }

        tx.commit().await.map_err(map_sqlx_err)?;
        debug!(
            video_id,
            count = renditions.len(),
            "saved video renditions (pg)"
        );
        Ok(())
    }

    async fn update_upload_offset_once(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<DateTime<Utc>>,
    ) -> CoreResult<()> {
        let received_bytes = u64_to_i64(bytes_received, "bytes_received")?;
        let now = Utc::now();
        let mut tx = self.begin_tx().await?;

        // Lock hierarchy: tenant_usage_counters -> videos -> upload_sessions.
        let meta_row = sqlx::query(
            "SELECT v.tenant_id, v.status
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id
             WHERE u.id = $1",
        )
        .bind(upload_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let Some(meta_row) = meta_row else {
            return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
        };
        let tenant_id: Option<String> = meta_row.try_get("tenant_id").map_err(map_sqlx_err)?;
        let video_status: String = meta_row.try_get("status").map_err(map_sqlx_err)?;
        let scoped = tenant_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        // Lock counter row first, then upload_sessions.
        adjust_tenant_storage_pg_tx(&mut tx, scoped, 0, None, now).await?;

        let urow = sqlx::query(
            "SELECT total_bytes, received_bytes
             FROM upload_sessions
             WHERE id = $1
             FOR UPDATE",
        )
        .bind(upload_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let Some(urow) = urow else {
            return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
        };
        let prev_total = i64_to_u64(
            urow.try_get("total_bytes").map_err(map_sqlx_err)?,
            "total_bytes",
        )?;
        let prev_recv = i64_to_u64(
            urow.try_get("received_bytes").map_err(map_sqlx_err)?,
            "received_bytes",
        )?;
        let prev_reserved = prev_total.max(prev_recv);
        let delta = bytes_received.saturating_sub(prev_reserved);

        if delta > 0 && !matches!(video_status.as_str(), "deleting" | "deleted") {
            adjust_tenant_storage_pg_tx(
                &mut tx,
                scoped,
                i64::try_from(delta).unwrap_or(i64::MAX),
                None,
                now,
            )
            .await?;
        }

        sqlx::query(
            "UPDATE upload_sessions
            SET received_bytes = $1,
                completed = CASE WHEN $2::timestamptz IS NOT NULL THEN TRUE ELSE completed END,
                completed_at = COALESCE($2, completed_at),
                updated_at = $3
            WHERE id = $4",
        )
        .bind(received_bytes)
        .bind(completed_at)
        .bind(now)
        .bind(upload_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn mark_upload_expired_once(
        &self,
        upload_id: &str,
        writer_token: &str,
    ) -> CoreResult<()> {
        let now = Utc::now();
        let mut tx = self.begin_tx().await?;

        // Lock hierarchy: videos -> upload_sessions.
        let video_id: Option<String> =
            sqlx::query_scalar("SELECT video_id FROM upload_sessions WHERE id = $1")
                .bind(upload_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;

        let Some(video_id) = video_id else {
            return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
        };

        let video_row =
            sqlx::query("SELECT status, webhook_url FROM videos WHERE id = $1 FOR UPDATE")
                .bind(&video_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        let Some(video_row) = video_row else {
            return Err(CoreError::NotFound(format!("video '{video_id}'")));
        };

        let row = sqlx::query(
            "SELECT completed, in_flight_token
            FROM upload_sessions
            WHERE id = $1
            FOR UPDATE",
        )
        .bind(upload_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let Some(row) = row else {
            return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
        };

        let completed: bool = row.try_get("completed").map_err(map_sqlx_err)?;
        let active_token: Option<String> = row.try_get("in_flight_token").map_err(map_sqlx_err)?;

        if completed || active_token.as_deref() != Some(writer_token) {
            return Err(CoreError::Conflict(format!(
                "upload '{upload_id}' writer lease lost or already completed"
            )));
        }

        let status_raw: String = video_row.try_get("status").map_err(map_sqlx_err)?;
        let webhook_url: Option<String> = video_row.try_get("webhook_url").map_err(map_sqlx_err)?;
        let status = VideoStatus::from_str(&status_raw)?;
        status.transition_to(VideoStatus::Failed)?;

        sqlx::query(
            "UPDATE upload_sessions
            SET completed = TRUE,
                completed_at = COALESCE(completed_at, $1),
                in_flight_token = NULL,
                in_flight_expires_at = NULL,
                updated_at = $1
            WHERE id = $2
              AND completed = FALSE
              AND in_flight_token = $3",
        )
        .bind(now)
        .bind(upload_id)
        .bind(writer_token)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        sqlx::query(
            "UPDATE videos
            SET status = 'failed',
                error_message = 'upload expired',
                updated_at = $1
            WHERE id = $2 AND status = 'uploading'",
        )
        .bind(now)
        .bind(&video_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        if let Some(target_url) = webhook_url
            .as_deref()
            .map(str::trim)
            .filter(|u| !u.is_empty())
        {
            let event =
                WebhookEvent::failed(&video_id, "upload expired", Some(target_url.to_string()));
            let payload_json = serde_json::to_string(&event).map_err(|err| {
                CoreError::External(format!("failed to serialize webhook event: {err}"))
            })?;
            let outbox_entry = WebhookOutboxEntry {
                id: new_id(),
                video_id,
                event_type: event.event_type,
                target_url: target_url.to_string(),
                payload_json,
                status: WebhookOutboxStatus::Pending,
                attempts: 0,
                max_attempts: 8,
                next_attempt_at: now,
                lease_token: None,
                last_error: None,
                created_at: now,
                updated_at: now,
            };
            insert_webhook_outbox_tx(&mut tx, &outbox_entry).await?;
        }

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn enqueue_video_deletion_once(&self, job: &DeletionJobRecord) -> CoreResult<()> {
        let mut tx = self.begin_tx().await?;

        // Lock hierarchy: tenant_usage_counters -> videos -> upload_sessions.
        let initial_row = sqlx::query("SELECT status, tenant_id FROM videos WHERE id = $1")
            .bind(&job.video_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

        let Some(initial_row) = initial_row else {
            return Err(CoreError::NotFound(format!("video '{}'", job.video_id)));
        };
        let initial_status: String = initial_row.try_get("status").map_err(map_sqlx_err)?;
        if initial_status == "deleted" {
            return Err(CoreError::NotFound(format!("video '{}'", job.video_id)));
        }
        let initial_tenant: Option<String> =
            initial_row.try_get("tenant_id").map_err(map_sqlx_err)?;
        let scoped_initial = initial_tenant
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        // Lock tenant_usage_counters BEFORE videos FOR UPDATE to prevent AB-BA deadlocks.
        adjust_tenant_storage_pg_tx(&mut tx, scoped_initial, 0, None, job.updated_at).await?;

        let locked_video =
            sqlx::query("SELECT status, tenant_id FROM videos WHERE id = $1 FOR UPDATE")
                .bind(&job.video_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
        let Some(locked_video) = locked_video else {
            return Err(CoreError::NotFound(format!("video '{}'", job.video_id)));
        };
        let status: String = locked_video.try_get("status").map_err(map_sqlx_err)?;
        if status == "deleted" {
            return Err(CoreError::NotFound(format!("video '{}'", job.video_id)));
        }
        let scoped_tenant: Option<String> =
            locked_video.try_get("tenant_id").map_err(map_sqlx_err)?;

        let reclaimed_i64 = u64_to_i64(job.reclaimed_bytes, "reclaimed_bytes")?;
        let attempts_i32 = i32::try_from(job.attempts).unwrap_or(i32::MAX);

        if !matches!(status.as_str(), "deleting" | "deleted") {
            let src_b: i64 = sqlx::query_scalar(
                "SELECT COALESCE(
                    (SELECT GREATEST(COALESCE(total_bytes, 0), COALESCE(received_bytes, 0))
                     FROM upload_sessions WHERE video_id = $1 ORDER BY created_at DESC LIMIT 1),
                    0
                )::BIGINT",
            )
            .bind(&job.video_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
            let rend_b: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(COALESCE(size_bytes, 0)), 0)::BIGINT FROM renditions WHERE video_id = $1",
            )
            .bind(&job.video_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
            let freed = src_b.saturating_add(rend_b);
            if freed > 0 {
                let scoped = scoped_tenant
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                adjust_tenant_storage_pg_tx(&mut tx, scoped, -freed, None, job.updated_at).await?;
            }
        }

        sqlx::query(
            "UPDATE videos
             SET status = 'deleting',
                 updated_at = $1
             WHERE id = $2 AND status NOT IN ('deleted', 'deleting')",
        )
        .bind(job.updated_at)
        .bind(&job.video_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        sqlx::query(
            "UPDATE webhook_outbox
             SET status = 'dead_letter',
                 lease_token = NULL,
                 last_error = COALESCE(last_error, 'video deleted'),
                 updated_at = $1
             WHERE video_id = $2 AND status = 'pending'",
        )
        .bind(job.updated_at)
        .bind(&job.video_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        sqlx::query(
            "UPDATE jobs
             SET status = 'cancelled',
                 claimed_by = NULL,
                 lease_expires_at = NULL,
                 last_error = COALESCE(last_error, 'video deleted'),
                 updated_at = $1
             WHERE video_id = $2 AND status IN ('pending', 'queued', 'leased', 'running')",
        )
        .bind(job.updated_at)
        .bind(&job.video_id)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        sqlx::query(
            "INSERT INTO deletion_jobs (
                id, video_id, tenant_id, storage_location, upload_id, multipart_upload_id,
                status, attempts, next_retry_at, last_error, reclaimed_bytes, created_at, updated_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
             ON CONFLICT(video_id) DO NOTHING",
        )
        .bind(&job.id)
        .bind(&job.video_id)
        .bind(job.tenant_id.as_deref())
        .bind(&job.storage_location)
        .bind(job.upload_id.as_deref())
        .bind(job.multipart_upload_id.as_deref())
        .bind(job.status.as_str())
        .bind(attempts_i32)
        .bind(job.next_retry_at)
        .bind(job.last_error.as_deref())
        .bind(reclaimed_i64)
        .bind(job.created_at)
        .bind(job.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn check_and_reserve_tenant_quota_once(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: Option<&IdempotencyRecord>,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        let now = Utc::now();
        let mut tx = self.begin_tx().await?;

        let scoped_tenant = asset
            .tenant_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let additional_bytes = upload.total_bytes.max(upload.received_bytes);
        let policy_opt = resolve_effective_tenant_quota_pg_tx(&mut tx, scoped_tenant).await?;
        let max_storage_bytes = policy_opt.as_ref().and_then(|p| p.max_storage_bytes);

        if let Some(idem) = idempotency {
            let existing_row = sqlx::query(
                "SELECT tenant_scope, idempotency_key, request_hash, response_status, response_body, created_at, expires_at
                 FROM idempotency_keys
                 WHERE tenant_scope = $1 AND idempotency_key = $2
                 FOR UPDATE",
            )
            .bind(&idem.tenant_scope)
            .bind(&idem.idempotency_key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

            if let Some(row) = existing_row {
                let existing = row_to_idempotency_record(&row)?;
                if existing.expires_at > now {
                    if existing.request_hash != idem.request_hash {
                        return Err(CoreError::Conflict(
                            "idempotency key already used with different request parameters"
                                .to_string(),
                        ));
                    }
                    tx.commit().await.map_err(map_sqlx_err)?;
                    return Ok(Some(existing));
                }
                sqlx::query(
                    "DELETE FROM idempotency_keys WHERE tenant_scope = $1 AND idempotency_key = $2",
                )
                .bind(&idem.tenant_scope)
                .bind(&idem.idempotency_key)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
            }
        }

        // Always lock tenant_usage_counters on quota admission even when additional_bytes == 0
        // so concurrent max_concurrent_uploads and max_storage_bytes checks serialize cleanly.
        adjust_tenant_storage_pg_tx(
            &mut tx,
            scoped_tenant,
            i64::try_from(additional_bytes).unwrap_or(i64::MAX),
            max_storage_bytes,
            now,
        )
        .await?;
        if let Some(policy) = policy_opt {
            if let Some(max_uploads) = policy.max_concurrent_uploads {
                let additional_uploads =
                    u32::from(asset.status == VideoStatus::Uploading && !upload.completed);
                let active_uploads =
                    count_active_uploads_pg_tx(&mut tx, scoped_tenant, now).await?;
                if active_uploads.saturating_add(additional_uploads) > max_uploads {
                    return Err(CoreError::QuotaExceeded(format!(
                        "tenant '{}' active uploads ({}) + {} exceeds max_concurrent_uploads ({max_uploads})",
                        policy.tenant_id, active_uploads, additional_uploads
                    )));
                }
            }
            if let Some(max_jobs) = policy.max_active_jobs {
                let active_jobs = count_active_jobs_pg_tx(&mut tx, scoped_tenant).await?;
                if active_jobs >= max_jobs {
                    return Err(CoreError::QuotaExceeded(format!(
                        "tenant '{}' active jobs ({active_jobs}) reached max_active_jobs ({max_jobs})",
                        policy.tenant_id
                    )));
                }
            }
        }

        if let Some(idem) = idempotency {
            if !upsert_idempotency_record_tx(&mut tx, idem, now).await? {
                tx.rollback().await.map_err(map_sqlx_err)?;
                let winning = self
                    .get_idempotency_record(&idem.tenant_scope, &idem.idempotency_key)
                    .await?
                    .ok_or_else(|| {
                        CoreError::Conflict("concurrent idempotency key conflict".to_string())
                    })?;
                if winning.request_hash != idem.request_hash {
                    return Err(CoreError::Conflict(
                        "idempotency key already used with different request parameters"
                            .to_string(),
                    ));
                }
                return Ok(Some(winning));
            }
        }

        insert_video_and_upload_tx(&mut tx, asset, upload).await?;
        tx.commit().await.map_err(map_sqlx_err)?;
        debug!(video_id = %asset.id, upload_id = %upload.id, "created video and upload session (pg)");
        Ok(None)
    }
}

static PG_RETRY_JITTER_SEQ: AtomicU64 = AtomicU64::new(1);

fn transient_retry_delay_ms(attempt: u32) -> u64 {
    let base_ms = 15u64.saturating_mul(u64::from(attempt + 1));
    let seq = PG_RETRY_JITTER_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let mut x = seq ^ nanos.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    base_ms.saturating_add(x % 25)
}

pub async fn retry_pg_transient<T, F, Fut>(mut op: F) -> CoreResult<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = CoreResult<T>>,
{
    for attempt in 0..3u32 {
        match op().await {
            Ok(val) => return Ok(val),
            Err(err) if attempt < 2 && is_pg_transient_core_err(&err) => {
                let delay_ms = transient_retry_delay_ms(attempt);
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!("retry loop returns before exit")
}

fn is_pg_transient_core_err(err: &CoreError) -> bool {
    err.is_transient_db_error()
}

async fn count_active_jobs_pg_tx(conn: &mut PgConnection, scoped: Option<&str>) -> CoreResult<u32> {
    let cnt: i64 = if let Some(tid) = scoped {
        sqlx::query_scalar(
            "SELECT COUNT(DISTINCT j.video_id)::BIGINT
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE v.tenant_id = $1
               AND v.status IN ('queued', 'processing')
               AND j.status IN ('pending', 'leased')",
        )
        .bind(tid)
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx_err)?
    } else {
        sqlx::query_scalar(
            "SELECT COUNT(DISTINCT j.video_id)::BIGINT
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE v.tenant_id IS NULL
               AND v.status IN ('queued', 'processing')
               AND j.status IN ('pending', 'leased')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx_err)?
    };
    Ok(u32::try_from(cnt.max(0)).unwrap_or(u32::MAX))
}

async fn count_active_uploads_pg_tx(
    conn: &mut PgConnection,
    scoped: Option<&str>,
    now: DateTime<Utc>,
) -> CoreResult<u32> {
    let cnt: i64 = if let Some(tid) = scoped {
        sqlx::query_scalar(
            "SELECT COUNT(*)::BIGINT
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id
             WHERE v.tenant_id = $1
               AND v.status = 'uploading'
               AND u.completed = FALSE
               AND (u.expires_at IS NULL OR u.expires_at > $2)",
        )
        .bind(tid)
        .bind(now)
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx_err)?
    } else {
        sqlx::query_scalar(
            "SELECT COUNT(*)::BIGINT
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id
             WHERE v.tenant_id IS NULL
               AND v.status = 'uploading'
               AND u.completed = FALSE
               AND (u.expires_at IS NULL OR u.expires_at > $1)",
        )
        .bind(now)
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx_err)?
    };
    Ok(u32::try_from(cnt.max(0)).unwrap_or(u32::MAX))
}

async fn ensure_tenant_counter_pg_tx(
    conn: &mut PgConnection,
    scoped: Option<&str>,
    now: DateTime<Utc>,
) -> CoreResult<String> {
    let label = scoped
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
        .unwrap_or("*")
        .to_string();
    let exists: Option<i32> =
        sqlx::query_scalar("SELECT 1 FROM tenant_usage_counters WHERE tenant_id = $1 LIMIT 1")
            .bind(&label)
            .fetch_optional(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;
    if exists.is_some() {
        return Ok(label);
    }

    sqlx::query(
        "WITH target_videos AS (
            SELECT id
            FROM videos v
            WHERE (($1 = '*' AND (v.tenant_id IS NULL OR BTRIM(v.tenant_id) = '')) OR v.tenant_id = $1)
              AND v.status NOT IN ('deleting', 'deleted')
         ),
         latest_uploads AS (
            SELECT DISTINCT ON (u.video_id)
                u.video_id,
                GREATEST(COALESCE(u.total_bytes, 0), COALESCE(u.received_bytes, 0))::BIGINT AS upload_bytes
            FROM upload_sessions u
            INNER JOIN target_videos tv ON tv.id = u.video_id
            ORDER BY u.video_id, u.created_at DESC
         ),
         rendition_totals AS (
            SELECT r.video_id, SUM(COALESCE(r.size_bytes, 0))::BIGINT AS rendition_bytes
            FROM renditions r
            INNER JOIN target_videos tv ON tv.id = r.video_id
            GROUP BY r.video_id
         )
         INSERT INTO tenant_usage_counters (tenant_id, used_storage_bytes, updated_at)
         SELECT
            $1,
            (COALESCE((SELECT SUM(upload_bytes) FROM latest_uploads), 0)
             + COALESCE((SELECT SUM(rendition_bytes) FROM rendition_totals), 0))::BIGINT,
            $2
         ON CONFLICT (tenant_id) DO NOTHING",
    )
    .bind(&label)
    .bind(now)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(label)
}

async fn get_counter_storage_bytes_pg_tx(conn: &mut PgConnection, label: &str) -> CoreResult<u64> {
    let v: Option<i64> = sqlx::query_scalar(
        "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = $1",
    )
    .bind(label)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(v.unwrap_or(0).max(0) as u64)
}

async fn adjust_tenant_storage_pg_tx(
    conn: &mut PgConnection,
    scoped: Option<&str>,
    delta_bytes: i64,
    max_storage_bytes: Option<u64>,
    now: DateTime<Utc>,
) -> CoreResult<()> {
    let label = ensure_tenant_counter_pg_tx(conn, scoped, now).await?;
    if delta_bytes > 0 {
        let max_i64 = max_storage_bytes.map(|b| i64::try_from(b).unwrap_or(i64::MAX));
        let updated: Option<i64> = sqlx::query_scalar(
            "UPDATE tenant_usage_counters
             SET used_storage_bytes = used_storage_bytes + $1,
                 updated_at = $2
             WHERE tenant_id = $3
               AND used_storage_bytes::NUMERIC + $1::NUMERIC <= 9223372036854775807::NUMERIC
               AND ($4::BIGINT IS NULL OR used_storage_bytes::NUMERIC + $1::NUMERIC <= $4::NUMERIC)
             RETURNING used_storage_bytes",
        )
        .bind(delta_bytes)
        .bind(now)
        .bind(&label)
        .bind(max_i64)
        .fetch_optional(&mut *conn)
        .await
        .map_err(map_sqlx_err)?;
        if updated.is_none() {
            let current = get_counter_storage_bytes_pg_tx(conn, &label).await?;
            let max_bytes = max_storage_bytes.unwrap_or(0);
            let projected = current.saturating_add(delta_bytes as u64);
            return Err(CoreError::QuotaExceeded(format!(
                "tenant '{label}' storage usage ({current} + {delta_bytes} = {projected} bytes) exceeds max_storage_bytes ({max_bytes} bytes)"
            )));
        }
    } else if delta_bytes < 0 {
        sqlx::query(
            "UPDATE tenant_usage_counters
             SET used_storage_bytes = GREATEST(0, used_storage_bytes + $1),
                 updated_at = $2
             WHERE tenant_id = $3",
        )
        .bind(delta_bytes)
        .bind(now)
        .bind(&label)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx_err)?;
    } else {
        let current: i64 = sqlx::query_scalar(
            "SELECT used_storage_bytes
             FROM tenant_usage_counters
             WHERE tenant_id = $1
             FOR UPDATE",
        )
        .bind(&label)
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx_err)?;
        if let Some(max_bytes) = max_storage_bytes {
            let current_u64 = current.max(0) as u64;
            if current_u64 > max_bytes {
                return Err(CoreError::QuotaExceeded(format!(
                    "tenant '{label}' storage usage ({current_u64} + 0 = {current_u64} bytes) exceeds max_storage_bytes ({max_bytes} bytes)"
                )));
            }
        }
    }
    Ok(())
}

fn row_to_tenant_quota_pg(row: &PgRow) -> CoreResult<TenantQuotaPolicy> {
    let max_storage: Option<i64> = row.try_get("max_storage_bytes").map_err(map_sqlx_err)?;
    let max_uploads: Option<i32> = row
        .try_get("max_concurrent_uploads")
        .map_err(map_sqlx_err)?;
    let max_jobs: Option<i32> = row.try_get("max_active_jobs").map_err(map_sqlx_err)?;
    let max_duration: Option<i64> = row
        .try_get("max_video_duration_secs")
        .map_err(map_sqlx_err)?;
    let max_pixels: Option<i64> = row.try_get("max_source_pixels").map_err(map_sqlx_err)?;

    Ok(TenantQuotaPolicy {
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        max_storage_bytes: max_storage
            .map(|v| i64_to_u64(v, "max_storage_bytes"))
            .transpose()?,
        max_concurrent_uploads: max_uploads
            .map(|v| i32_to_u32(v, "max_concurrent_uploads"))
            .transpose()?,
        max_active_jobs: max_jobs
            .map(|v| i32_to_u32(v, "max_active_jobs"))
            .transpose()?,
        max_video_duration_secs: max_duration
            .map(|v| i64_to_u64(v, "max_video_duration_secs"))
            .transpose()?,
        max_source_pixels: max_pixels
            .map(|v| i64_to_u64(v, "max_source_pixels"))
            .transpose()?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
    })
}

async fn get_tenant_quota_pg_tx(
    conn: &mut PgConnection,
    tenant_id: &str,
) -> CoreResult<Option<TenantQuotaPolicy>> {
    let row = sqlx::query(
        "SELECT tenant_id, max_storage_bytes, max_concurrent_uploads, max_active_jobs,
                max_video_duration_secs, max_source_pixels, updated_at
         FROM tenant_quotas
         WHERE tenant_id = $1",
    )
    .bind(tenant_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;

    row.as_ref().map(row_to_tenant_quota_pg).transpose()
}

async fn resolve_effective_tenant_quota_pg_tx(
    conn: &mut PgConnection,
    tenant_id: Option<&str>,
) -> CoreResult<Option<TenantQuotaPolicy>> {
    if let Some(tid) = tenant_id.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(specific) = get_tenant_quota_pg_tx(conn, tid).await? {
            return Ok(Some(specific));
        }
    }
    get_tenant_quota_pg_tx(conn, "*").await
}

/// Checks whether `tenant_id` is below its effective `max_active_jobs` quota inside an active PostgreSQL transaction.
pub async fn check_tenant_active_jobs_quota_pg_tx(
    conn: &mut PgConnection,
    tenant_id: Option<&str>,
) -> CoreResult<()> {
    let scoped = tenant_id
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*");
    let Some(policy) = resolve_effective_tenant_quota_pg_tx(conn, scoped).await? else {
        return Ok(());
    };
    let Some(max_jobs) = policy.max_active_jobs else {
        return Ok(());
    };
    let label = scoped.unwrap_or("*");
    let active_jobs_i64: i64 = if let Some(tid) = scoped {
        sqlx::query_scalar(
            "SELECT COUNT(DISTINCT j.video_id)::BIGINT
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE v.tenant_id = $1
               AND v.status IN ('queued', 'processing')
               AND j.status IN ('pending', 'leased')",
        )
        .bind(tid)
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx_err)?
    } else {
        sqlx::query_scalar(
            "SELECT COUNT(DISTINCT j.video_id)::BIGINT
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE v.tenant_id IS NULL
               AND v.status IN ('queued', 'processing')
               AND j.status IN ('pending', 'leased')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx_err)?
    };
    let active_jobs = u32::try_from(active_jobs_i64).map_err(|_| {
        CoreError::Database(format!(
            "out-of-range u32 in 'active_jobs': {active_jobs_i64}"
        ))
    })?;
    if active_jobs >= max_jobs {
        return Err(CoreError::QuotaExceeded(format!(
            "tenant '{label}' active jobs ({active_jobs}) reached max_active_jobs ({max_jobs})"
        )));
    }
    Ok(())
}

async fn get_tenant_usage_pg_tx(
    conn: &mut PgConnection,
    tenant_id: Option<&str>,
    now: DateTime<Utc>,
) -> CoreResult<TenantUsageSummary> {
    let scoped = tenant_id
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*");
    let label = scoped.unwrap_or("*").to_string();

    let (source_bytes, rendition_bytes, active_uploads, active_jobs): (i64, i64, i64, i64) =
        if let Some(tid) = scoped {
            let sb: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(
                    GREATEST(COALESCE(u.total_bytes, 0), COALESCE(u.received_bytes, 0))
                ), 0)::BIGINT
                 FROM videos v
                 LEFT JOIN upload_sessions u ON u.video_id = v.id
                 WHERE v.tenant_id = $1
                   AND v.status NOT IN ('deleting', 'deleted')",
            )
            .bind(tid)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let rb: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(COALESCE(r.size_bytes, 0)), 0)::BIGINT
                 FROM videos v
                 INNER JOIN renditions r ON r.video_id = v.id
                 WHERE v.tenant_id = $1
                   AND v.status NOT IN ('deleting', 'deleted')",
            )
            .bind(tid)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let au: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)::BIGINT
                 FROM upload_sessions u
                 INNER JOIN videos v ON v.id = u.video_id
                 WHERE v.tenant_id = $1
                   AND v.status = 'uploading'
                   AND u.completed = FALSE
                   AND (u.expires_at IS NULL OR u.expires_at > $2)",
            )
            .bind(tid)
            .bind(now)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let aj: i64 = sqlx::query_scalar(
                "SELECT COUNT(DISTINCT j.video_id)::BIGINT
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE v.tenant_id = $1
                   AND v.status IN ('queued', 'processing')
                   AND j.status IN ('pending', 'leased')",
            )
            .bind(tid)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            (sb, rb, au, aj)
        } else {
            let sb: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(
                    GREATEST(COALESCE(u.total_bytes, 0), COALESCE(u.received_bytes, 0))
                ), 0)::BIGINT
                 FROM videos v
                 LEFT JOIN upload_sessions u ON u.video_id = v.id
                 WHERE v.tenant_id IS NULL
                   AND v.status NOT IN ('deleting', 'deleted')",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let rb: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(COALESCE(r.size_bytes, 0)), 0)::BIGINT
                 FROM videos v
                 INNER JOIN renditions r ON r.video_id = v.id
                 WHERE v.tenant_id IS NULL
                   AND v.status NOT IN ('deleting', 'deleted')",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let au: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)::BIGINT
                 FROM upload_sessions u
                 INNER JOIN videos v ON v.id = u.video_id
                 WHERE v.tenant_id IS NULL
                   AND v.status = 'uploading'
                   AND u.completed = FALSE
                   AND (u.expires_at IS NULL OR u.expires_at > $1)",
            )
            .bind(now)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let aj: i64 = sqlx::query_scalar(
                "SELECT COUNT(DISTINCT j.video_id)::BIGINT
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE v.tenant_id IS NULL
                   AND v.status IN ('queued', 'processing')
                   AND j.status IN ('pending', 'leased')",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            (sb, rb, au, aj)
        };

    let used_storage_bytes = i64_to_u64(source_bytes, "source_bytes")?
        .saturating_add(i64_to_u64(rendition_bytes, "rendition_bytes")?);

    Ok(TenantUsageSummary {
        tenant_id: label,
        used_storage_bytes,
        active_uploads: u32::try_from(active_uploads).map_err(|_| {
            CoreError::Database(format!(
                "out-of-range u32 in 'active_uploads': {active_uploads}"
            ))
        })?,
        active_jobs: u32::try_from(active_jobs).map_err(|_| {
            CoreError::Database(format!("out-of-range u32 in 'active_jobs': {active_jobs}"))
        })?,
    })
}

struct PgMaintenanceLock {
    pool: PgPool,
    lock_key: i64,
    holder_id: String,
}

#[async_trait]
impl MaintenanceLockGuard for PgMaintenanceLock {
    async fn release(self: Box<Self>) {
        let _ =
            sqlx::query("DELETE FROM maintenance_leases WHERE lock_key = $1 AND holder_id = $2")
                .bind(self.lock_key)
                .bind(&self.holder_id)
                .execute(&self.pool)
                .await;
    }
}

fn pg_row_to_admin_job_record(row: &PgRow, now: DateTime<Utc>) -> CoreResult<AdminJobRecord> {
    let raw_status: String = row.try_get("status").map_err(map_sqlx_err)?;
    let attempts_raw: i32 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let max_attempts_raw: i32 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
    let progress_raw: i32 = row.try_get("progress_pct").map_err(map_sqlx_err)?;
    let status = normalize_admin_job_status(&raw_status);
    let lease_expires_at: Option<DateTime<Utc>> =
        row.try_get("lease_expires_at").map_err(map_sqlx_err)?;
    let is_lease_expired = is_lease_expired_at(&status, lease_expires_at, now);
    let job_kind: String = row.try_get("job_kind").map_err(map_sqlx_err)?;
    let parent_job_id: Option<String> = row.try_get("parent_job_id").map_err(map_sqlx_err)?;
    let chunk_index_raw: Option<i32> = row.try_get("chunk_index").map_err(map_sqlx_err)?;
    let chunk_index = chunk_index_raw
        .map(|v| i32_to_u32(v, "chunk_index"))
        .transpose()?;
    let dispatch_gen_raw: i32 = row.try_get("dispatch_generation").map_err(map_sqlx_err)?;

    Ok(AdminJobRecord {
        job_id: row.try_get("job_id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        status,
        attempt: i32_to_u32(attempts_raw, "attempts")?,
        max_attempts: i32_to_u32(max_attempts_raw, "max_attempts")?,
        claimed_by: row.try_get("claimed_by").map_err(map_sqlx_err)?,
        lease_expires_at,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        stage_detail: row.try_get("stage_detail").map_err(map_sqlx_err)?,
        progress_pct: i32_to_u8(progress_raw, "progress_pct")?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
        is_lease_expired,
        job_kind,
        parent_job_id,
        chunk_index,
        dispatch_generation: i32_to_u32(dispatch_gen_raw, "dispatch_generation")?,
    })
}

fn pg_row_to_runtime_policy(row: &PgRow) -> CoreResult<RuntimePolicySnapshot> {
    let media_json: String = row.try_get("media_json").map_err(map_sqlx_err)?;
    let auth_json: String = row.try_get("auth_json").map_err(map_sqlx_err)?;
    let dispatch_json: String = row.try_get("dispatch_json").map_err(map_sqlx_err)?;
    let extras_json: Option<String> = row.try_get("extras_json").ok();
    let version: i64 = row.try_get("version").map_err(map_sqlx_err)?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at").map_err(map_sqlx_err)?;
    deserialize_runtime_policy_parts(
        &media_json,
        &auth_json,
        &dispatch_json,
        extras_json.as_deref(),
        version,
        updated_at,
    )
}

fn pg_row_to_deployment_manifest(row: &PgRow) -> CoreResult<DeploymentManifestRecord> {
    Ok(DeploymentManifestRecord {
        version: row.try_get("version").map_err(map_sqlx_err)?,
        checksum_sha256: row.try_get("checksum_sha256").map_err(map_sqlx_err)?,
        manifest_yaml: row.try_get("manifest_yaml").map_err(map_sqlx_err)?,
        applied_by: row.try_get("applied_by").map_err(map_sqlx_err)?,
        applied_at: row.try_get("applied_at").map_err(map_sqlx_err)?,
        status: row.try_get("status").map_err(map_sqlx_err)?,
    })
}

fn pg_row_to_api_key(row: &PgRow) -> CoreResult<ApiKeyRecord> {
    let roles_raw: String = row.try_get("roles_json").map_err(map_sqlx_err)?;
    Ok(ApiKeyRecord {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        name: row.try_get("name").map_err(map_sqlx_err)?,
        key_prefix: row.try_get("key_prefix").map_err(map_sqlx_err)?,
        key_hash_hex: row.try_get("key_hash").map_err(map_sqlx_err)?,
        roles: deserialize_roles_json(&roles_raw)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        created_by: row.try_get("created_by").map_err(map_sqlx_err)?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        expires_at: row.try_get("expires_at").map_err(map_sqlx_err)?,
        revoked_at: row.try_get("revoked_at").map_err(map_sqlx_err)?,
        last_used_at: row.try_get("last_used_at").map_err(map_sqlx_err)?,
    })
}

fn pg_row_to_auth_policy_state(row: &PgRow) -> CoreResult<AuthPolicyState> {
    let policy_json: String = row.try_get("policy_json").map_err(map_sqlx_err)?;
    let encrypted_secrets_json: Option<String> = row
        .try_get("encrypted_secrets_json")
        .map_err(map_sqlx_err)?;
    let version: i64 = row.try_get("version").map_err(map_sqlx_err)?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at").map_err(map_sqlx_err)?;
    deserialize_auth_policy_json(&policy_json, encrypted_secrets_json, version, updated_at)
}

async fn clear_pg_default_for_tenant(
    conn: &mut PgConnection,
    tenant_id: Option<&str>,
) -> CoreResult<()> {
    match tenant_id {
        Some(tid) => {
            sqlx::query(
                "UPDATE storage_profiles
                 SET is_default_upload = FALSE, version = version + 1
                 WHERE tenant_id = $1 AND is_default_upload = TRUE",
            )
            .bind(tid)
            .execute(conn)
            .await
            .map_err(map_sqlx_err)?;
        }
        None => {
            sqlx::query(
                "UPDATE storage_profiles
                 SET is_default_upload = FALSE, version = version + 1
                 WHERE tenant_id IS NULL AND is_default_upload = TRUE",
            )
            .execute(conn)
            .await
            .map_err(map_sqlx_err)?;
        }
    }
    Ok(())
}

fn pg_row_to_storage_profile(row: &PgRow) -> CoreResult<StorageProfileRecord> {
    Ok(StorageProfileRecord {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        provider: row.try_get("provider").map_err(map_sqlx_err)?,
        config_json: row.try_get("config_json").map_err(map_sqlx_err)?,
        encrypted_secrets_json: row
            .try_get("encrypted_secrets_json")
            .map_err(map_sqlx_err)?,
        is_default_upload: row.try_get("is_default_upload").map_err(map_sqlx_err)?,
        enabled: row.try_get("enabled").map_err(map_sqlx_err)?,
        version: row.try_get("version").map_err(map_sqlx_err)?,
        last_verified_at: row.try_get("last_verified_at").map_err(map_sqlx_err)?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
    })
}

async fn insert_video_and_upload_tx(
    conn: &mut PgConnection,
    asset: &VideoAsset,
    upload: &UploadSession,
) -> CoreResult<()> {
    let total_bytes = u64_to_i64(upload.total_bytes, "total_bytes")?;
    let received_bytes = u64_to_i64(upload.received_bytes, "received_bytes")?;
    let completed_at = upload.completed.then_some(upload.updated_at);
    let source_width = asset
        .source_width
        .map(|v| u32_to_i32(v, "source_width"))
        .transpose()?;
    let source_height = asset
        .source_height
        .map(|v| u32_to_i32(v, "source_height"))
        .transpose()?;

    sqlx::query(
        "INSERT INTO videos (
            id, tenant_id, title, original_filename, source_type, manifest_mode,
            status, progress_pct, stage_detail, source_key, hls_master_key, dash_manifest_key,
            poster_key, storyboard_key, has_dash, duration_secs, source_width,
            source_height, webhook_url, error_message, storage_location, encryption_mode, created_at, updated_at
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9, $10, $11, $12,
            $13, $14, $15, $16, $17,
            $18, $19, $20, $21, $22, $23, $24
        )",
    )
    .bind(&asset.id)
    .bind(&asset.tenant_id)
    .bind(&asset.title)
    .bind(&asset.original_filename)
    .bind(asset.source_type.as_str())
    .bind(asset.manifest_mode.as_str())
    .bind(asset.status.as_str())
    .bind(i32::from(asset.progress_pct))
    .bind(&asset.stage_detail)
    .bind(&asset.source_key)
    .bind(&asset.hls_master_key)
    .bind(&asset.dash_manifest_key)
    .bind(&asset.poster_key)
    .bind(&asset.storyboard_key)
    .bind(asset.has_dash)
    .bind(asset.duration_secs)
    .bind(source_width)
    .bind(source_height)
    .bind(&asset.webhook_url)
    .bind(&asset.error_message)
    .bind(if asset.storage_location.trim().is_empty() {
        "local"
    } else {
        asset.storage_location.trim()
    })
    .bind(asset.encryption_mode.as_deref())
    .bind(asset.created_at)
    .bind(asset.updated_at)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;

    sqlx::query(
        "INSERT INTO upload_sessions (
            id, video_id, target_key, storage_upload_id, total_bytes,
            received_bytes, completed, completed_at, created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
    )
    .bind(&upload.id)
    .bind(&upload.video_id)
    .bind(&upload.target_key)
    .bind(&upload.storage_upload_id)
    .bind(total_bytes)
    .bind(received_bytes)
    .bind(upload.completed)
    .bind(completed_at)
    .bind(upload.created_at)
    .bind(upload.updated_at)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;

    Ok(())
}

async fn upsert_idempotency_record_tx(
    conn: &mut PgConnection,
    record: &IdempotencyRecord,
    now: DateTime<Utc>,
) -> CoreResult<bool> {
    let result = sqlx::query(
        "INSERT INTO idempotency_keys (
            tenant_scope, idempotency_key, request_hash, response_status, response_body, created_at, expires_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT(tenant_scope, idempotency_key) DO UPDATE SET
            request_hash = EXCLUDED.request_hash,
            response_status = EXCLUDED.response_status,
            response_body = EXCLUDED.response_body,
            created_at = EXCLUDED.created_at,
            expires_at = EXCLUDED.expires_at
        WHERE idempotency_keys.expires_at <= $8",
    )
    .bind(&record.tenant_scope)
    .bind(&record.idempotency_key)
    .bind(&record.request_hash)
    .bind(i32::from(record.response_status))
    .bind(&record.response_body)
    .bind(record.created_at)
    .bind(record.expires_at)
    .bind(now)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(result.rows_affected() > 0)
}

async fn insert_webhook_outbox_tx(
    conn: &mut PgConnection,
    entry: &WebhookOutboxEntry,
) -> CoreResult<()> {
    let attempts = u32_to_i32(entry.attempts, "attempts")?;
    let max_attempts = u32_to_i32(entry.max_attempts, "max_attempts")?;

    sqlx::query(
        "INSERT INTO webhook_outbox (
            id, video_id, event_type, target_url, payload_json, status,
            attempts, max_attempts, next_attempt_at, lease_token, last_error, created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
    )
    .bind(&entry.id)
    .bind(&entry.video_id)
    .bind(&entry.event_type)
    .bind(&entry.target_url)
    .bind(&entry.payload_json)
    .bind(entry.status.as_str())
    .bind(attempts)
    .bind(max_attempts)
    .bind(entry.next_attempt_at)
    .bind(&entry.lease_token)
    .bind(&entry.last_error)
    .bind(entry.created_at)
    .bind(entry.updated_at)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(())
}

fn u32_to_i32(value: u32, field: &str) -> CoreResult<i32> {
    i32::try_from(value)
        .map_err(|_| CoreError::Validation(format!("{field} value {value} exceeds i32::MAX")))
}

fn i32_to_u8(value: i32, field: &str) -> CoreResult<u8> {
    u8::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u8 in '{field}': {value}")))
}

fn i32_to_u16(value: i32, field: &str) -> CoreResult<u16> {
    u16::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u16 in '{field}': {value}")))
}

fn i32_to_u32(value: i32, field: &str) -> CoreResult<u32> {
    u32::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u32 in '{field}': {value}")))
}

fn row_to_video_asset(row: &PgRow) -> CoreResult<VideoAsset> {
    let source_type_raw: String = row.try_get("source_type").map_err(map_sqlx_err)?;
    let manifest_mode_raw: String = row.try_get("manifest_mode").map_err(map_sqlx_err)?;
    let status_raw: String = row.try_get("status").map_err(map_sqlx_err)?;
    let progress_pct_raw: i32 = row.try_get("progress_pct").map_err(map_sqlx_err)?;
    let source_width_raw: Option<i32> = row.try_get("source_width").map_err(map_sqlx_err)?;
    let source_height_raw: Option<i32> = row.try_get("source_height").map_err(map_sqlx_err)?;

    Ok(VideoAsset {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        title: row.try_get("title").map_err(map_sqlx_err)?,
        original_filename: row.try_get("original_filename").map_err(map_sqlx_err)?,
        source_type: SourceType::from_str(&source_type_raw)?,
        manifest_mode: ManifestMode::from_str(&manifest_mode_raw)?,
        status: VideoStatus::from_str(&status_raw)?,
        progress_pct: i32_to_u8(progress_pct_raw, "progress_pct")?,
        stage_detail: row.try_get("stage_detail").map_err(map_sqlx_err)?,
        source_key: row.try_get("source_key").map_err(map_sqlx_err)?,
        hls_master_key: row.try_get("hls_master_key").map_err(map_sqlx_err)?,
        dash_manifest_key: row.try_get("dash_manifest_key").map_err(map_sqlx_err)?,
        poster_key: row.try_get("poster_key").map_err(map_sqlx_err)?,
        storyboard_key: row.try_get("storyboard_key").map_err(map_sqlx_err)?,
        has_dash: row.try_get("has_dash").map_err(map_sqlx_err)?,
        duration_secs: row.try_get("duration_secs").map_err(map_sqlx_err)?,
        source_width: source_width_raw
            .map(|v| i32_to_u32(v, "source_width"))
            .transpose()?,
        source_height: source_height_raw
            .map(|v| i32_to_u32(v, "source_height"))
            .transpose()?,
        webhook_url: row.try_get("webhook_url").map_err(map_sqlx_err)?,
        error_message: row.try_get("error_message").map_err(map_sqlx_err)?,
        storage_location: row
            .try_get::<Option<String>, _>("storage_location")
            .map_err(map_sqlx_err)?
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "local".to_string()),
        encryption_mode: row.try_get("encryption_mode").unwrap_or(None),
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
    })
}

fn row_to_rendition(row: &PgRow) -> CoreResult<Rendition> {
    let codec_raw: String = row.try_get("codec").map_err(map_sqlx_err)?;
    let audio_codec_raw: Option<String> = row.try_get("audio_codec").map_err(map_sqlx_err)?;
    let width_raw: i32 = row.try_get("width").map_err(map_sqlx_err)?;
    let height_raw: i32 = row.try_get("height").map_err(map_sqlx_err)?;
    let bitrate_raw: i32 = row.try_get("bitrate_kbps").map_err(map_sqlx_err)?;
    let audio_kbps_raw: Option<i32> = row.try_get("audio_kbps").map_err(map_sqlx_err)?;
    let size_bytes_raw: Option<i64> = row.try_get("size_bytes").map_err(map_sqlx_err)?;

    Ok(Rendition {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        profile_name: row.try_get("profile_name").map_err(map_sqlx_err)?,
        codec: Codec::from_str(&codec_raw)?,
        audio_codec: audio_codec_raw
            .as_deref()
            .map(AudioCodec::from_str)
            .transpose()?,
        width: i32_to_u32(width_raw, "width")?,
        height: i32_to_u32(height_raw, "height")?,
        bitrate_kbps: i32_to_u32(bitrate_raw, "bitrate_kbps")?,
        audio_kbps: audio_kbps_raw
            .map(|v| i32_to_u32(v, "audio_kbps"))
            .transpose()?,
        playlist_key: row.try_get("playlist_key").map_err(map_sqlx_err)?,
        size_bytes: size_bytes_raw
            .map(|v| i64_to_u64(v, "size_bytes"))
            .transpose()?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
    })
}

fn row_to_upload_session(row: &PgRow) -> CoreResult<UploadSession> {
    let total_bytes_raw: i64 = row.try_get("total_bytes").map_err(map_sqlx_err)?;
    let received_bytes_raw: i64 = row.try_get("received_bytes").map_err(map_sqlx_err)?;

    Ok(UploadSession {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        target_key: row.try_get("target_key").map_err(map_sqlx_err)?,
        storage_upload_id: row.try_get("storage_upload_id").map_err(map_sqlx_err)?,
        total_bytes: i64_to_u64(total_bytes_raw, "total_bytes")?,
        received_bytes: i64_to_u64(received_bytes_raw, "received_bytes")?,
        completed: row.try_get("completed").map_err(map_sqlx_err)?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
    })
}

fn row_to_upload_part(row: &PgRow) -> CoreResult<UploadPartRecord> {
    let part_number_raw: i32 = row.try_get("part_number").map_err(map_sqlx_err)?;
    let offset_start_raw: i64 = row.try_get("offset_start").map_err(map_sqlx_err)?;
    let size_bytes_raw: i64 = row.try_get("size_bytes").map_err(map_sqlx_err)?;

    Ok(UploadPartRecord {
        upload_id: row.try_get("upload_id").map_err(map_sqlx_err)?,
        part_number: i32_to_u32(part_number_raw, "part_number")?,
        storage_key: row.try_get("storage_key").map_err(map_sqlx_err)?,
        offset_start: i64_to_u64(offset_start_raw, "offset_start")?,
        size_bytes: i64_to_u64(size_bytes_raw, "size_bytes")?,
    })
}

fn row_to_idempotency_record(row: &PgRow) -> CoreResult<IdempotencyRecord> {
    let status_raw: i32 = row.try_get("response_status").map_err(map_sqlx_err)?;

    Ok(IdempotencyRecord {
        tenant_scope: row.try_get("tenant_scope").map_err(map_sqlx_err)?,
        idempotency_key: row.try_get("idempotency_key").map_err(map_sqlx_err)?,
        request_hash: row.try_get("request_hash").map_err(map_sqlx_err)?,
        response_status: i32_to_u16(status_raw, "response_status")?,
        response_body: row.try_get("response_body").map_err(map_sqlx_err)?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        expires_at: row.try_get("expires_at").map_err(map_sqlx_err)?,
    })
}

fn row_to_webhook_outbox(row: &PgRow) -> CoreResult<WebhookOutboxEntry> {
    let status_raw: String = row.try_get("status").map_err(map_sqlx_err)?;
    let attempts_raw: i32 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let max_attempts_raw: i32 = row.try_get("max_attempts").map_err(map_sqlx_err)?;

    Ok(WebhookOutboxEntry {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        event_type: row.try_get("event_type").map_err(map_sqlx_err)?,
        target_url: row.try_get("target_url").map_err(map_sqlx_err)?,
        payload_json: row.try_get("payload_json").map_err(map_sqlx_err)?,
        status: WebhookOutboxStatus::from_str(&status_raw)?,
        attempts: i32_to_u32(attempts_raw, "attempts")?,
        max_attempts: i32_to_u32(max_attempts_raw, "max_attempts")?,
        next_attempt_at: row.try_get("next_attempt_at").map_err(map_sqlx_err)?,
        lease_token: row.try_get("lease_token").map_err(map_sqlx_err)?,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
    })
}

fn pg_row_to_upload_resumption_meta(row: &PgRow) -> CoreResult<UploadResumptionMeta> {
    Ok(UploadResumptionMeta {
        upload_id: row.try_get("id").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        upload_fingerprint: row.try_get("upload_fingerprint").map_err(map_sqlx_err)?,
        upload_strategy: row.try_get("upload_strategy").map_err(map_sqlx_err)?,
        multipart_upload_id: row.try_get("multipart_upload_id").map_err(map_sqlx_err)?,
        last_activity_at: row.try_get("last_activity_at").map_err(map_sqlx_err)?,
        expires_at: row.try_get("expires_at").map_err(map_sqlx_err)?,
    })
}

fn pg_row_to_deletion_job(row: &PgRow) -> CoreResult<DeletionJobRecord> {
    let status_raw: String = row.try_get("status").map_err(map_sqlx_err)?;
    let attempts_raw: i32 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let reclaimed_raw: i64 = row.try_get("reclaimed_bytes").map_err(map_sqlx_err)?;

    Ok(DeletionJobRecord {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        storage_location: row.try_get("storage_location").map_err(map_sqlx_err)?,
        upload_id: row.try_get("upload_id").map_err(map_sqlx_err)?,
        multipart_upload_id: row.try_get("multipart_upload_id").map_err(map_sqlx_err)?,
        status: DeletionJobStatus::from_str(&status_raw)?,
        attempts: i32_to_u32(attempts_raw, "attempts")?,
        next_retry_at: row.try_get("next_retry_at").map_err(map_sqlx_err)?,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        reclaimed_bytes: i64_to_u64(reclaimed_raw, "reclaimed_bytes")?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
    })
}

async fn insert_webhook_outbox_pg(
    conn: &mut PgConnection,
    entry: &WebhookOutboxEntry,
) -> CoreResult<()> {
    sqlx::query(
        "INSERT INTO webhook_outbox (
            id, video_id, event_type, target_url, payload_json, status,
            attempts, max_attempts, next_attempt_at, lease_token, last_error,
            created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
    )
    .bind(&entry.id)
    .bind(&entry.video_id)
    .bind(&entry.event_type)
    .bind(&entry.target_url)
    .bind(&entry.payload_json)
    .bind(entry.status.as_str())
    .bind(i32::try_from(entry.attempts).unwrap_or(i32::MAX))
    .bind(i32::try_from(entry.max_attempts).unwrap_or(i32::MAX))
    .bind(entry.next_attempt_at)
    .bind(&entry.lease_token)
    .bind(&entry.last_error)
    .bind(entry.created_at)
    .bind(entry.updated_at)
    .execute(conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(())
}

fn pg_row_to_admin_worker_record(
    row: &PgRow,
    now: DateTime<Utc>,
    stale_after_secs: i64,
) -> CoreResult<AdminWorkerRecord> {
    let last_heartbeat_at: DateTime<Utc> =
        row.try_get("last_heartbeat_at").map_err(map_sqlx_err)?;
    let started_at: DateTime<Utc> = row.try_get("started_at").map_err(map_sqlx_err)?;
    let is_stale = now.signed_duration_since(last_heartbeat_at).num_seconds() > stale_after_secs;
    Ok(AdminWorkerRecord {
        worker_id: row.try_get("worker_id").map_err(map_sqlx_err)?,
        hostname: row.try_get("hostname").map_err(map_sqlx_err)?,
        server_mode: row.try_get("server_mode").map_err(map_sqlx_err)?,
        executor_kind: row.try_get("executor_kind").map_err(map_sqlx_err)?,
        accel: row.try_get("accel").map_err(map_sqlx_err)?,
        active_jobs: i32_to_u32(
            row.try_get("active_jobs").map_err(map_sqlx_err)?,
            "active_jobs",
        )?,
        max_concurrent_jobs: i32_to_u32(
            row.try_get("max_concurrent_jobs").map_err(map_sqlx_err)?,
            "max_concurrent_jobs",
        )?,
        free_staging_bytes: i64_to_u64(
            row.try_get("free_staging_bytes").map_err(map_sqlx_err)?,
            "free_staging_bytes",
        )?,
        total_staging_bytes: i64_to_u64(
            row.try_get("total_staging_bytes").map_err(map_sqlx_err)?,
            "total_staging_bytes",
        )?,
        last_heartbeat_at,
        started_at,
        is_stale,
    })
}

fn pg_row_to_execution_log(row: &PgRow) -> CoreResult<ExecutionLogEntry> {
    Ok(ExecutionLogEntry {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        occurred_at: row.try_get("occurred_at").map_err(map_sqlx_err)?,
        level: row.try_get("level").map_err(map_sqlx_err)?,
        component: row.try_get("component").map_err(map_sqlx_err)?,
        target: row.try_get("target").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        job_id: row.try_get("job_id").map_err(map_sqlx_err)?,
        upload_id: row.try_get("upload_id").map_err(map_sqlx_err)?,
        worker_id: row.try_get("worker_id").map_err(map_sqlx_err)?,
        stage: row.try_get("stage").map_err(map_sqlx_err)?,
        message: row.try_get("message").map_err(map_sqlx_err)?,
        details_json: row.try_get("details_json").map_err(map_sqlx_err)?,
    })
}

fn pg_row_to_admin_upload_record(row: &PgRow, now: DateTime<Utc>) -> CoreResult<AdminUploadRecord> {
    let received_bytes = i64_to_u64(
        row.try_get("received_bytes").map_err(map_sqlx_err)?,
        "received_bytes",
    )?;
    let total_bytes = i64_to_u64(
        row.try_get("total_bytes").map_err(map_sqlx_err)?,
        "total_bytes",
    )?;
    let parts_raw: i64 = row.try_get("parts_completed").map_err(map_sqlx_err)?;
    let parts_completed = u32::try_from(parts_raw.max(0)).unwrap_or(u32::MAX);
    let completed: bool = row.try_get("completed").map_err(map_sqlx_err)?;
    let video_pct = i32_to_u8(
        row.try_get("progress_pct").map_err(map_sqlx_err)?,
        "progress_pct",
    )?;
    let created_at: DateTime<Utc> = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at").map_err(map_sqlx_err)?;
    let last_activity_at: Option<DateTime<Utc>> =
        row.try_get("last_activity_at").map_err(map_sqlx_err)?;
    let expires_at: Option<DateTime<Utc>> = row.try_get("expires_at").map_err(map_sqlx_err)?;
    let progress_pct = if completed {
        100
    } else if total_bytes > 0 && received_bytes > 0 {
        ((received_bytes.saturating_mul(100)) / total_bytes).min(99) as u8
    } else {
        video_pct.min(99)
    };
    let (is_stalled, is_expired) = compute_upload_stalled_expired(
        last_activity_at.unwrap_or(updated_at),
        expires_at,
        completed,
        now,
    );

    Ok(AdminUploadRecord {
        upload_id: row.try_get("upload_id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        title: row.try_get("title").map_err(map_sqlx_err)?,
        original_filename: row.try_get("original_filename").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        storage_location: row.try_get("storage_location").map_err(map_sqlx_err)?,
        upload_strategy: row.try_get("upload_strategy").map_err(map_sqlx_err)?,
        multipart_upload_id: row.try_get("multipart_upload_id").map_err(map_sqlx_err)?,
        received_bytes,
        total_bytes,
        parts_completed,
        progress_pct,
        completed,
        is_stalled,
        is_expired,
        last_activity_at,
        expires_at,
        created_at,
        updated_at,
    })
}

fn pg_row_to_admin_video_record(row: &PgRow) -> CoreResult<AdminVideoRecord> {
    let dash_key: Option<String> = row.try_get("dash_manifest_key").map_err(map_sqlx_err)?;
    let w_raw: Option<i32> = row.try_get("source_width").map_err(map_sqlx_err)?;
    let h_raw: Option<i32> = row.try_get("source_height").map_err(map_sqlx_err)?;
    let original_filename: Option<String> =
        row.try_get("original_filename").map_err(map_sqlx_err)?;
    let title: String = row
        .try_get::<Option<String>, _>("title")
        .map_err(map_sqlx_err)?
        .unwrap_or_else(|| original_filename.clone().unwrap_or_default());
    Ok(AdminVideoRecord {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        title,
        original_filename,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        status: row.try_get("status").map_err(map_sqlx_err)?,
        progress_pct: i32_to_u8(
            row.try_get("progress_pct").map_err(map_sqlx_err)?,
            "progress_pct",
        )?,
        stage_detail: row.try_get("stage_detail").map_err(map_sqlx_err)?,
        storage_location: row.try_get("storage_location").map_err(map_sqlx_err)?,
        encryption_mode: row.try_get("encryption_mode").map_err(map_sqlx_err)?,
        duration_secs: row.try_get("duration_secs").map_err(map_sqlx_err)?,
        source_width: w_raw.map(|v| i32_to_u32(v, "source_width")).transpose()?,
        source_height: h_raw.map(|v| i32_to_u32(v, "source_height")).transpose()?,
        has_dash: dash_key.as_deref().is_some_and(|s| !s.trim().is_empty()),
        error_message: row.try_get("error_message").map_err(map_sqlx_err)?,
        stage_timings_json: row.try_get("stage_timings_json").map_err(map_sqlx_err)?,
        created_at: row.try_get("created_at").map_err(map_sqlx_err)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_err)?,
    })
}
