//! SQLite and PostgreSQL [`MetadataStore`] implementations with embedded migrations.

pub mod control_bus;
pub mod postgres;

use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
pub use control_bus::{connect_control_bus, PostgresNotifyControlBus};
pub use postgres::PostgresMetadataStore;
use sqlx::pool::PoolConnection;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow};
use sqlx::{Row, Sqlite, SqliteConnection, SqlitePool};
use stream_core::{
    new_id, validate_tenant_quota_id, AdminJobRecord, AdminOverviewSnapshot, AdminUploadRecord,
    AdminVideoRecord, AdminWorkerRecord, ApiKeyRecord, AudioCodec, AuditEvent,
    AuthIdpAttachmentSpec, AuthPolicyState, Codec, CoreError, CoreResult, DatabaseBackendKind,
    DatabaseConfig, DeletionJobRecord, DeletionJobStatus, DeploymentManifestRecord,
    DispatchPolicySpec, ExecutionLogEntry, ExecutionLogFilter, FinalizeVideoCompletion,
    IdempotencyRecord, JobQueueSummary, MaintenanceLockGuard, ManifestMode, MediaDefaultsSpec,
    MetadataStore, Rendition, RuntimePolicySnapshot, SourceType, StorageKeys, StorageProfileRecord,
    TenantQuotaPolicy, TenantUsageSummary, UploadBacklogSummary, UploadPartRecord,
    UploadResumptionMeta, UploadSession, VideoAsset, VideoCursor, VideoLibrarySummary, VideoStatus,
    WebhookEvent, WebhookOutboxEntry, WebhookOutboxStatus,
};
use tracing::{debug, info};

pub(crate) const OUTBOX_LEASE_SECS: i64 = 60;

/// Connected database metadata backend dispatching transparently between SQLite and PostgreSQL.
#[derive(Debug, Clone)]
pub enum MetadataBackend {
    Sqlite(SqliteMetadataStore),
    Postgres(PostgresMetadataStore),
}

impl MetadataBackend {
    /// Returns the concrete backend wrapped as a trait-object [`MetadataStore`].
    pub fn store(&self) -> Arc<dyn MetadataStore> {
        match self {
            Self::Sqlite(store) => Arc::new(store.clone()),
            Self::Postgres(store) => Arc::new(store.clone()),
        }
    }
}

/// Connects the metadata backend indicated by [`DatabaseConfig::url`], running embedded
/// migrations only when `run_migrations` is `true`.
pub async fn connect_metadata_backend_with_migrations(
    cfg: &DatabaseConfig,
    run_migrations: bool,
) -> CoreResult<MetadataBackend> {
    match cfg.backend_kind()? {
        DatabaseBackendKind::Sqlite => Ok(MetadataBackend::Sqlite(
            SqliteMetadataStore::connect_with_config_and_migrations(cfg, run_migrations).await?,
        )),
        DatabaseBackendKind::Postgres => {
            let store = if run_migrations {
                PostgresMetadataStore::connect_and_migrate(cfg).await?
            } else {
                PostgresMetadataStore::connect_pool_only(cfg).await?
            };
            Ok(MetadataBackend::Postgres(store))
        }
    }
}

/// Connects the metadata backend indicated by [`DatabaseConfig::url`] without running migrations.
pub async fn connect_metadata_backend_pool_only(
    cfg: &DatabaseConfig,
) -> CoreResult<MetadataBackend> {
    connect_metadata_backend_with_migrations(cfg, false).await
}

/// Connects and migrates the metadata backend indicated by [`DatabaseConfig::url`].
pub async fn connect_metadata_backend(cfg: &DatabaseConfig) -> CoreResult<MetadataBackend> {
    connect_metadata_backend_with_migrations(cfg, true).await
}

/// Connects and migrates the metadata backend using mode-appropriate pool sizing
/// and bounded exponential backoff up to `cfg.connect_retry_max_wait_secs`.
pub async fn connect_metadata_backend_with_retry<F, Fut>(
    cfg: &DatabaseConfig,
    mode: stream_core::ServerMode,
    shutdown: tokio_util::sync::CancellationToken,
    mut connect_fn: F,
) -> CoreResult<MetadataBackend>
where
    F: FnMut(DatabaseConfig) -> Fut,
    Fut: std::future::Future<Output = CoreResult<MetadataBackend>>,
{
    let mut effective_cfg = cfg.clone();
    effective_cfg.max_connections = cfg.effective_max_connections(mode);

    let max_wait = std::time::Duration::from_secs(cfg.connect_retry_max_wait_secs);
    let started = tokio::time::Instant::now();
    let mut delay = std::time::Duration::from_millis(250);
    let mut attempt: u32 = 0;

    loop {
        attempt += 1;
        match connect_fn(effective_cfg.clone()).await {
            Ok(backend) => return Ok(backend),
            Err(err) => {
                let elapsed = started.elapsed();
                if elapsed >= max_wait {
                    return Err(err);
                }
                let remaining = max_wait.saturating_sub(elapsed);
                let sleep_dur = delay.min(remaining);
                if sleep_dur.is_zero() {
                    return Err(err);
                }
                tracing::warn!(
                    attempt,
                    retry_in_ms = sleep_dur.as_millis() as u64,
                    error = %err,
                    "metadata database not ready yet; retrying startup connection"
                );
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        return Err(CoreError::External("database startup connection cancelled by shutdown".into()));
                    }
                    _ = tokio::time::sleep(sleep_dur) => {}
                }
                delay = (delay * 2).min(std::time::Duration::from_secs(5));
            }
        }
    }
}

/// Production helper connecting the metadata backend for `mode` with bounded startup retry,
/// running migrations only when `run_migrations` is `true`.
pub async fn connect_metadata_backend_for_mode_with_migrations(
    cfg: &DatabaseConfig,
    mode: stream_core::ServerMode,
    run_migrations: bool,
    shutdown: tokio_util::sync::CancellationToken,
) -> CoreResult<MetadataBackend> {
    connect_metadata_backend_with_retry(cfg, mode, shutdown, move |c| async move {
        connect_metadata_backend_with_migrations(&c, run_migrations).await
    })
    .await
}

/// Production helper connecting the metadata backend for `mode` with bounded startup retry.
///
/// Embedded migrations run only for [`stream_core::ServerMode::All`] and
/// [`stream_core::ServerMode::Api`]; worker modes connect pool-only without running migrations.
pub async fn connect_metadata_backend_for_mode(
    cfg: &DatabaseConfig,
    mode: stream_core::ServerMode,
    shutdown: tokio_util::sync::CancellationToken,
) -> CoreResult<MetadataBackend> {
    let run_migrations = matches!(
        mode,
        stream_core::ServerMode::All | stream_core::ServerMode::Api
    );
    connect_metadata_backend_for_mode_with_migrations(cfg, mode, run_migrations, shutdown).await
}

/// Internal parameter object for [`SqliteMetadataStore::commit_upload_chunk_inner`].
struct ChunkCommit<'a> {
    upload_id: &'a str,
    writer_token: &'a str,
    expected_offset: u64,
    new_offset: u64,
    completed_at: Option<DateTime<Utc>>,
    part: Option<&'a UploadPartRecord>,
    release_lease: bool,
    enforce_storage_quota: bool,
}

/// Persistent SQLite metadata store implementing [`MetadataStore`].
#[derive(Debug, Clone)]
pub struct SqliteMetadataStore {
    pool: SqlitePool,
}

impl SqliteMetadataStore {
    /// Connects to a SQLite database URL, configures WAL/foreign keys/busy timeout,
    /// creates missing parent directories for file-backed URLs, and runs embedded migrations.
    pub async fn connect_and_migrate(database_url: &str) -> CoreResult<Self> {
        let cfg = DatabaseConfig {
            url: database_url.to_string(),
            ..DatabaseConfig::default()
        };
        Self::connect_with_config(&cfg).await
    }

    /// Connects using [`DatabaseConfig`] pool tuning and runs embedded SQLite migrations.
    pub async fn connect_with_config(cfg: &DatabaseConfig) -> CoreResult<Self> {
        Self::connect_with_config_and_migrations(cfg, true).await
    }

    /// Connects using [`DatabaseConfig`] pool tuning without running SQLite migrations.
    pub async fn connect_pool_only_with_config(cfg: &DatabaseConfig) -> CoreResult<Self> {
        Self::connect_with_config_and_migrations(cfg, false).await
    }

    /// Connects using [`DatabaseConfig`] pool tuning, running embedded migrations only when
    /// `run_migrations` is `true`.
    pub async fn connect_with_config_and_migrations(
        cfg: &DatabaseConfig,
        run_migrations: bool,
    ) -> CoreResult<Self> {
        let database_url = cfg.url.trim();
        let mut options = SqliteConnectOptions::from_str(database_url)
            .map_err(|err| CoreError::Validation(format!("invalid sqlite database URL: {err}")))?;

        let is_memory = is_in_memory_sqlite(database_url, &options);
        if !is_memory {
            let filename = options.get_filename();
            if let Some(parent) = filename.parent() {
                if !parent.as_os_str().is_empty() {
                    tokio::fs::create_dir_all(parent).await.map_err(|err| {
                        CoreError::Database(format!(
                            "failed to create sqlite parent directory '{}': {err}",
                            parent.display()
                        ))
                    })?;
                }
            }
            options = options.create_if_missing(run_migrations);
        }

        options = options
            .journal_mode(SqliteJournalMode::Wal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_millis(5000));

        // Keep in-memory SQLite databases on a single pooled connection so `:memory:`
        // state is never fragmented across isolated connections.
        let max_connections = if is_memory {
            1
        } else {
            cfg.max_connections.max(1)
        };
        let pool = SqlitePoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(cfg.acquire_timeout_secs.max(1)))
            .connect_with(options)
            .await
            .map_err(map_sqlx_err)?;

        if run_migrations {
            sqlx::migrate!("./migrations")
                .run(&pool)
                .await
                .map_err(|err| CoreError::Database(format!("failed to run migrations: {err}")))?;
        }

        info!(
            is_memory,
            max_connections, run_migrations, "sqlite metadata store ready"
        );
        Ok(Self { pool })
    }

    /// Returns a reference to the underlying SQLite connection pool.
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    async fn commit_upload_chunk_inner(&self, commit: ChunkCommit<'_>) -> CoreResult<()> {
        let ChunkCommit {
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            completed_at,
            part,
            release_lease,
            enforce_storage_quota,
        } = commit;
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
            u64_to_i64(p.offset_start, "offset_start")?;
            u64_to_i64(p.size_bytes, "size_bytes")?;
        }

        let now = Utc::now();
        let completed_ts = completed_at.map(to_sqlite_ts);
        let now_ts = to_sqlite_ts(now);

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let mut tenant_for_counter: Option<String> = None;
            let mut delta_storage_bytes: u64 = 0;
            let row = sqlx::query(
                "SELECT u.total_bytes, u.received_bytes, v.tenant_id
                 FROM upload_sessions u
                 INNER JOIN videos v ON v.id = u.video_id
                 WHERE u.id = ?1",
            )
            .bind(upload_id)
            .fetch_optional(tx.conn())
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
                    resolve_effective_tenant_quota_sqlite_tx(tx.conn(), scoped)
                        .await?
                        .and_then(|p| p.max_storage_bytes)
                } else {
                    None
                };
                adjust_tenant_storage_sqlite_tx(
                    tx.conn(),
                    scoped,
                    i64::try_from(delta_storage_bytes).unwrap_or(i64::MAX),
                    max_bytes,
                    &now_ts,
                )
                .await?;
            }

            let result = sqlx::query(
                "UPDATE upload_sessions
                SET received_bytes = ?1,
                    completed = CASE WHEN ?2 IS NOT NULL THEN 1 ELSE completed END,
                    completed_at = COALESCE(?2, completed_at),
                    in_flight_token = CASE WHEN ?7 = 1 THEN NULL ELSE in_flight_token END,
                    in_flight_expires_at = CASE WHEN ?7 = 1 THEN NULL ELSE in_flight_expires_at END,
                    updated_at = ?3
                WHERE id = ?4
                  AND completed = 0
                  AND received_bytes = ?5
                  AND in_flight_token = ?6",
            )
            .bind(new_i64)
            .bind(&completed_ts)
            .bind(&now_ts)
            .bind(upload_id)
            .bind(expected_i64)
            .bind(writer_token)
            .bind(bool_to_i64(release_lease))
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if result.rows_affected() == 0 {
                let exists: Option<String> =
                    sqlx::query_scalar("SELECT id FROM upload_sessions WHERE id = ?1")
                        .bind(upload_id)
                        .fetch_optional(tx.conn())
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
                let offset_start_i64 = u64_to_i64(p.offset_start, "offset_start")?;
                let size_bytes_i64 = u64_to_i64(p.size_bytes, "size_bytes")?;
                sqlx::query(
                    "INSERT INTO upload_parts (
                        upload_id, part_number, storage_key, offset_start, size_bytes, created_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                    ON CONFLICT(upload_id, part_number) DO UPDATE SET
                        storage_key = excluded.storage_key,
                        offset_start = excluded.offset_start,
                        size_bytes = excluded.size_bytes",
                )
                .bind(&p.upload_id)
                .bind(i64::from(p.part_number))
                .bind(&p.storage_key)
                .bind(offset_start_i64)
                .bind(size_bytes_i64)
                .bind(&now_ts)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
            }

            Ok::<(), CoreError>(())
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
}

#[async_trait]
impl MetadataStore for SqliteMetadataStore {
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
            WHERE id = ?1",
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
                      AND tenant_id = ?1
                      AND (created_at, id) < (?2, ?3)
                    ORDER BY created_at DESC, id DESC
                    LIMIT ?4",
                )
                .bind(tid)
                .bind(to_sqlite_ts(cur.created_at))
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
                      AND (created_at, id) < (?1, ?2)
                    ORDER BY created_at DESC, id DESC
                    LIMIT ?3",
                )
                .bind(to_sqlite_ts(cur.created_at))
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
                      AND tenant_id = ?1
                    ORDER BY created_at DESC, id DESC
                    LIMIT ?2 OFFSET ?3",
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
                    LIMIT ?1 OFFSET ?2",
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

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let current_str: Option<String> =
                sqlx::query_scalar("SELECT status FROM videos WHERE id = ?1")
                    .bind(video_id)
                    .fetch_optional(tx.conn())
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
            let now = to_sqlite_ts(Utc::now());

            sqlx::query(
                "UPDATE videos
                SET status = ?1,
                    progress_pct = COALESCE(?2, progress_pct),
                    stage_detail = COALESCE(?3, stage_detail),
                    error_message = CASE
                        WHEN ?4 IS NOT NULL THEN ?4
                        WHEN ?5 = 1 THEN NULL
                        ELSE error_message
                    END,
                    updated_at = ?6
                WHERE id = ?7",
            )
            .bind(next.as_str())
            .bind(progress_pct.map(i64::from))
            .bind(next_stage)
            .bind(error_message)
            .bind(bool_to_i64(clear_error))
            .bind(now)
            .bind(video_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if let Some(entry) = outbox {
                insert_webhook_outbox_tx(tx.conn(), entry).await?;
            }

            Ok::<(), CoreError>(())
        }
        .await;

        match res {
            Ok(()) => {
                tx.commit().await?;
                debug!(video_id, next = next.as_str(), "transitioned video status");
                Ok(())
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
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
        let now = to_sqlite_ts(Utc::now());
        let res = sqlx::query(
            "UPDATE videos
            SET progress_pct = ?1,
                stage_detail = COALESCE(?2, stage_detail),
                updated_at = ?3
            WHERE id = ?4 AND status = 'processing'",
        )
        .bind(i64::from(progress_pct))
        .bind(stage_detail)
        .bind(now)
        .bind(video_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        if res.rows_affected() == 0 {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM videos WHERE id = ?1")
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
        let now = to_sqlite_ts(Utc::now());

        let result = sqlx::query(
            "UPDATE videos
            SET duration_secs = ?1,
                source_width = ?2,
                source_height = ?3,
                has_dash = ?4,
                hls_master_key = ?5,
                dash_manifest_key = ?6,
                poster_key = ?7,
                updated_at = ?8
            WHERE id = ?9",
        )
        .bind(duration_secs)
        .bind(i64::from(width))
        .bind(i64::from(height))
        .bind(bool_to_i64(has_dash))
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
        let now = to_sqlite_ts(Utc::now());
        let result = sqlx::query(
            "UPDATE videos
             SET encryption_mode = ?1,
                 updated_at = ?2
             WHERE id = ?3",
        )
        .bind(mode_val)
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

    async fn set_storyboard_key(
        &self,
        video_id: &str,
        storyboard_key: Option<&str>,
    ) -> CoreResult<()> {
        let now = to_sqlite_ts(Utc::now());
        let result = sqlx::query(
            "UPDATE videos
            SET storyboard_key = ?1,
                updated_at = ?2
            WHERE id = ?3",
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

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let vrow = sqlx::query("SELECT tenant_id, status FROM videos WHERE id = ?1")
                .bind(video_id)
                .fetch_optional(tx.conn())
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
                "SELECT COALESCE(SUM(COALESCE(size_bytes, 0)), 0) FROM renditions WHERE video_id = ?1",
            )
            .bind(video_id)
            .fetch_one(tx.conn())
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
                adjust_tenant_storage_sqlite_tx(
                    tx.conn(),
                    scoped,
                    delta,
                    None,
                    &to_sqlite_ts(Utc::now()),
                )
                .await?;
            }

            sqlx::query("DELETE FROM renditions WHERE video_id = ?1")
                .bind(video_id)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;

            for rendition in renditions {
                let size_bytes = rendition
                    .size_bytes
                    .map(|bytes| u64_to_i64(bytes, "size_bytes"))
                    .transpose()?;

                sqlx::query(
                    "INSERT INTO renditions (
                        id, video_id, profile_name, codec, audio_codec, width, height,
                        bitrate_kbps, audio_kbps, playlist_key, size_bytes, created_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                )
                .bind(&rendition.id)
                .bind(&rendition.video_id)
                .bind(&rendition.profile_name)
                .bind(rendition.codec.as_str())
                .bind(rendition.audio_codec.map(|c| c.as_str()))
                .bind(i64::from(rendition.width))
                .bind(i64::from(rendition.height))
                .bind(i64::from(rendition.bitrate_kbps))
                .bind(rendition.audio_kbps.map(i64::from))
                .bind(&rendition.playlist_key)
                .bind(size_bytes)
                .bind(to_sqlite_ts(rendition.created_at))
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
            }

            Ok::<(), CoreError>(())
        }
        .await;

        match res {
            Ok(()) => {
                tx.commit().await?;
                debug!(video_id, count = renditions.len(), "saved video renditions");
                Ok(())
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn get_renditions(&self, video_id: &str) -> CoreResult<Vec<Rendition>> {
        let rows = sqlx::query(
            "SELECT
                id, video_id, profile_name, codec, audio_codec, width, height,
                bitrate_kbps, audio_kbps, playlist_key, size_bytes, created_at
            FROM renditions
            WHERE video_id = ?1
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
            WHERE id = ?1",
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
            WHERE video_id = ?1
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
        let received_bytes = u64_to_i64(bytes_received, "bytes_received")?;
        let completed_ts = completed_at.map(to_sqlite_ts);
        let now = to_sqlite_ts(Utc::now());

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let row = sqlx::query(
                "SELECT u.total_bytes, u.received_bytes, v.tenant_id, v.status
                 FROM upload_sessions u
                 INNER JOIN videos v ON v.id = u.video_id
                 WHERE u.id = ?1",
            )
            .bind(upload_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let Some(row) = row else {
                return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
            };
            let prev_total = i64_to_u64(
                row.try_get("total_bytes").map_err(map_sqlx_err)?,
                "total_bytes",
            )?;
            let prev_recv = i64_to_u64(
                row.try_get("received_bytes").map_err(map_sqlx_err)?,
                "received_bytes",
            )?;
            let tenant_id: Option<String> = row.try_get("tenant_id").map_err(map_sqlx_err)?;
            let video_status: String = row.try_get("status").map_err(map_sqlx_err)?;
            let prev_reserved = prev_total.max(prev_recv);
            let delta = bytes_received.saturating_sub(prev_reserved);
            if delta > 0 && !matches!(video_status.as_str(), "deleting" | "deleted") {
                let scoped = tenant_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                adjust_tenant_storage_sqlite_tx(
                    tx.conn(),
                    scoped,
                    i64::try_from(delta).unwrap_or(i64::MAX),
                    None,
                    &now,
                )
                .await?;
            }

            sqlx::query(
                "UPDATE upload_sessions
                SET received_bytes = ?1,
                    completed = CASE WHEN ?2 IS NOT NULL THEN 1 ELSE completed END,
                    completed_at = COALESCE(?2, completed_at),
                    updated_at = ?3
                WHERE id = ?4",
            )
            .bind(received_bytes)
            .bind(completed_ts)
            .bind(&now)
            .bind(upload_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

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
        let now_ts = to_sqlite_ts(now);
        let expires_ts = to_sqlite_ts(now + chrono::Duration::seconds(lease_secs));

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let result = sqlx::query(
                "UPDATE upload_sessions
                SET in_flight_token = ?1,
                    in_flight_expires_at = ?2,
                    updated_at = ?3
                WHERE id = ?4
                  AND completed = 0
                  AND received_bytes = ?5
                  AND (in_flight_token IS NULL OR in_flight_expires_at <= ?3)",
            )
            .bind(writer_token)
            .bind(&expires_ts)
            .bind(&now_ts)
            .bind(upload_id)
            .bind(expected_i64)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if result.rows_affected() == 1 {
                return Ok(());
            }

            let row = sqlx::query(
                "SELECT completed, received_bytes, in_flight_token, in_flight_expires_at
                FROM upload_sessions
                WHERE id = ?1",
            )
            .bind(upload_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let Some(row) = row else {
                return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
            };

            let completed: i64 = row.try_get("completed").map_err(map_sqlx_err)?;
            let received_bytes: i64 = row.try_get("received_bytes").map_err(map_sqlx_err)?;
            let active_token: Option<String> =
                row.try_get("in_flight_token").map_err(map_sqlx_err)?;

            if completed != 0 {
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
        let now_ts = to_sqlite_ts(now);
        let expires_ts = to_sqlite_ts(now + chrono::Duration::seconds(lease_secs));

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let result = sqlx::query(
                "UPDATE upload_sessions
                SET in_flight_expires_at = ?1,
                    updated_at = ?2
                WHERE id = ?3
                  AND completed = 0
                  AND in_flight_token = ?4",
            )
            .bind(&expires_ts)
            .bind(&now_ts)
            .bind(upload_id)
            .bind(writer_token)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if result.rows_affected() == 1 {
                return Ok(());
            }

            let exists: Option<String> =
                sqlx::query_scalar("SELECT id FROM upload_sessions WHERE id = ?1")
                    .bind(upload_id)
                    .fetch_optional(tx.conn())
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

    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.commit_upload_chunk_inner(ChunkCommit {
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
        self.commit_upload_chunk_inner(ChunkCommit {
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
        self.commit_upload_chunk_inner(ChunkCommit {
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
        let now_ts = to_sqlite_ts(Utc::now());
        sqlx::query(
            "UPDATE upload_sessions
            SET in_flight_token = NULL,
                in_flight_expires_at = NULL,
                updated_at = ?1
            WHERE id = ?2 AND in_flight_token = ?3",
        )
        .bind(now_ts)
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

        let now = Utc::now();
        let now_ts = to_sqlite_ts(now);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let video_id: Option<String> =
                sqlx::query_scalar("SELECT video_id FROM upload_sessions WHERE id = ?1")
                    .bind(upload_id)
                    .fetch_optional(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;

            let Some(video_id) = video_id else {
                return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
            };

            let video_row = sqlx::query("SELECT status, webhook_url FROM videos WHERE id = ?1")
                .bind(&video_id)
                .fetch_optional(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
            let Some(video_row) = video_row else {
                return Err(CoreError::NotFound(format!("video '{video_id}'")));
            };

            let row = sqlx::query(
                "SELECT completed, in_flight_token
                FROM upload_sessions
                WHERE id = ?1",
            )
            .bind(upload_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let Some(row) = row else {
                return Err(CoreError::NotFound(format!("upload session '{upload_id}'")));
            };

            let completed: i64 = row.try_get("completed").map_err(map_sqlx_err)?;
            let active_token: Option<String> =
                row.try_get("in_flight_token").map_err(map_sqlx_err)?;

            if completed != 0 || active_token.as_deref() != Some(writer_token) {
                return Err(CoreError::Conflict(format!(
                    "upload '{upload_id}' writer lease lost or already completed"
                )));
            }

            let status_raw: String = video_row.try_get("status").map_err(map_sqlx_err)?;
            let webhook_url: Option<String> =
                video_row.try_get("webhook_url").map_err(map_sqlx_err)?;
            let status = VideoStatus::from_str(&status_raw)?;
            status.transition_to(VideoStatus::Failed)?;

            sqlx::query(
                "UPDATE upload_sessions
                SET completed = 1,
                    completed_at = COALESCE(completed_at, ?1),
                    in_flight_token = NULL,
                    in_flight_expires_at = NULL,
                    updated_at = ?1
                WHERE id = ?2
                  AND completed = 0
                  AND in_flight_token = ?3",
            )
            .bind(&now_ts)
            .bind(upload_id)
            .bind(writer_token)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            sqlx::query(
                "UPDATE videos
                SET status = 'failed',
                    error_message = 'upload expired',
                    updated_at = ?1
                WHERE id = ?2 AND status = 'uploading'",
            )
            .bind(&now_ts)
            .bind(&video_id)
            .execute(tx.conn())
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
                insert_webhook_outbox_tx(tx.conn(), &outbox_entry).await?;
            }

            Ok::<(), CoreError>(())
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

    async fn list_upload_parts(&self, upload_id: &str) -> CoreResult<Vec<UploadPartRecord>> {
        let rows = sqlx::query(
            "SELECT upload_id, part_number, storage_key, offset_start, size_bytes
            FROM upload_parts
            WHERE upload_id = ?1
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
        let cutoff_ts = to_sqlite_ts(older_than);
        let now_ts = to_sqlite_ts(Utc::now());
        let rows = sqlx::query(
            "SELECT
                u.id, u.video_id, u.target_key, u.storage_upload_id, u.total_bytes,
                u.received_bytes, u.completed, u.created_at, u.updated_at
            FROM upload_sessions u
            INNER JOIN videos v ON v.id = u.video_id
            WHERE u.completed = 0
              AND v.status = 'uploading'
              AND (
                  (u.expires_at IS NOT NULL AND u.expires_at <= ?2)
                  OR (
                      u.expires_at IS NULL
                      AND (
                          (u.last_activity_at IS NOT NULL AND u.last_activity_at < ?1)
                          OR (u.last_activity_at IS NULL AND u.updated_at < ?1)
                      )
                  )
              )
              AND (u.in_flight_token IS NULL OR u.in_flight_expires_at <= ?2)
            ORDER BY u.expires_at ASC, u.updated_at ASC, u.id ASC
            LIMIT ?3",
        )
        .bind(cutoff_ts)
        .bind(now_ts)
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
            WHERE tenant_scope = ?1 AND idempotency_key = ?2",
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
        let now_ts = to_sqlite_ts(now);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let existing = sqlx::query(
                "SELECT tenant_scope, idempotency_key, request_hash, response_status, response_body, created_at, expires_at
                FROM idempotency_keys
                WHERE tenant_scope = ?1 AND idempotency_key = ?2",
            )
            .bind(&record.tenant_scope)
            .bind(&record.idempotency_key)
            .fetch_optional(tx.conn())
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

            upsert_idempotency_record_tx(tx.conn(), record, &now_ts).await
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

    async fn prune_expired_idempotency_keys(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<u64> {
        let now_ts = to_sqlite_ts(now);
        let result = sqlx::query(
            "DELETE FROM idempotency_keys
            WHERE rowid IN (
                SELECT rowid FROM idempotency_keys
                WHERE expires_at <= ?1
                LIMIT ?2
            )",
        )
        .bind(&now_ts)
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(result.rows_affected())
    }

    async fn enqueue_webhook_outbox(&self, entry: &WebhookOutboxEntry) -> CoreResult<()> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = insert_webhook_outbox_tx(tx.conn(), entry).await;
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

    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        let now_ts = to_sqlite_ts(now);
        let claim_until = now + chrono::Duration::seconds(OUTBOX_LEASE_SECS);
        let claim_until_ts = to_sqlite_ts(claim_until);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            sqlx::query(
                "UPDATE webhook_outbox
                SET status = 'dead_letter',
                    lease_token = NULL,
                    last_error = 'video deleted',
                    updated_at = ?1
                WHERE status = 'pending'
                  AND video_id IN (SELECT id FROM videos WHERE status IN ('deleted', 'deleting'))",
            )
            .bind(&now_ts)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let rows = sqlx::query(
                "SELECT
                    w.id, w.video_id, w.event_type, w.target_url, w.payload_json, w.status,
                    w.attempts, w.max_attempts, w.next_attempt_at, w.lease_token, w.last_error,
                    w.created_at, w.updated_at
                FROM webhook_outbox w
                INNER JOIN videos v ON v.id = w.video_id
                WHERE w.status = 'pending'
                  AND w.next_attempt_at <= ?1
                  AND v.status NOT IN ('deleted', 'deleting')
                ORDER BY w.next_attempt_at ASC, w.created_at ASC, w.id ASC
                LIMIT ?2",
            )
            .bind(&now_ts)
            .bind(i64::from(limit))
            .fetch_all(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let mut entries = Vec::with_capacity(rows.len());
            for row in &rows {
                let mut entry = row_to_webhook_outbox(row)?;
                let lease_token = new_id();
                sqlx::query(
                    "UPDATE webhook_outbox
                    SET next_attempt_at = ?1,
                        lease_token = ?2,
                        updated_at = ?3
                    WHERE id = ?4 AND status = 'pending'",
                )
                .bind(&claim_until_ts)
                .bind(&lease_token)
                .bind(&now_ts)
                .bind(&entry.id)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;

                entry.next_attempt_at = claim_until;
                entry.lease_token = Some(lease_token);
                entry.updated_at = now;
                entries.push(entry);
            }

            Ok::<Vec<WebhookOutboxEntry>, CoreError>(entries)
        }
        .await;

        match res {
            Ok(entries) => {
                tx.commit().await?;
                Ok(entries)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn mark_webhook_delivered(&self, id: &str, lease_token: &str) -> CoreResult<bool> {
        let now_ts = to_sqlite_ts(Utc::now());
        let result = sqlx::query(
            "UPDATE webhook_outbox
            SET status = 'delivered',
                lease_token = NULL,
                last_error = NULL,
                updated_at = ?1
            WHERE id = ?2
              AND status = 'pending'
              AND lease_token = ?3",
        )
        .bind(&now_ts)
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
        let now_ts = to_sqlite_ts(Utc::now());
        let next_ts = to_sqlite_ts(next_attempt_at);
        let status = if dead_letter {
            WebhookOutboxStatus::DeadLetter.as_str()
        } else {
            WebhookOutboxStatus::Pending.as_str()
        };

        let result = sqlx::query(
            "UPDATE webhook_outbox
            SET status = ?1,
                attempts = ?2,
                next_attempt_at = ?3,
                lease_token = NULL,
                last_error = ?4,
                updated_at = ?5
            WHERE id = ?6
              AND status = 'pending'
              AND lease_token = ?7",
        )
        .bind(status)
        .bind(i64::from(attempts))
        .bind(&next_ts)
        .bind(last_error)
        .bind(&now_ts)
        .bind(id)
        .bind(lease_token)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        Ok(result.rows_affected() == 1)
    }

    async fn health_check(&self) -> CoreResult<()> {
        sqlx::query_scalar::<_, i64>("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .map(|_| ())
            .map_err(map_sqlx_err)
    }

    async fn record_audit_event(&self, event: &AuditEvent) -> CoreResult<()> {
        let occurred_at = to_sqlite_ts(event.occurred_at);
        sqlx::query(
            "INSERT INTO audit_events (
                id, occurred_at, actor_subject, actor_role, tenant_id,
                action, target_type, target_id, outcome, source_ip, metadata_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        )
        .bind(&event.id)
        .bind(occurred_at)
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
                     WHERE tenant_id = ?1
                     ORDER BY occurred_at DESC, id DESC
                     LIMIT ?2",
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
                     LIMIT ?1",
            )
            .bind(limit_i64)
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx_err)?,
        };
        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            let occurred_raw: String = row.try_get("occurred_at").map_err(map_sqlx_err)?;
            events.push(AuditEvent {
                id: row.try_get("id").map_err(map_sqlx_err)?,
                occurred_at: from_sqlite_ts(&occurred_raw, "occurred_at")?,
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

        rows.iter().map(row_to_storage_profile).collect()
    }

    async fn get_storage_profile(&self, id: &str) -> CoreResult<Option<StorageProfileRecord>> {
        let row = sqlx::query(
            "SELECT id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
             FROM storage_profiles
             WHERE id = ?1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_storage_profile).transpose()
    }

    async fn upsert_storage_profile(
        &self,
        profile: &StorageProfileRecord,
        expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileRecord> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let now_ts = to_sqlite_ts(profile.updated_at);
        let verified_ts = profile.last_verified_at.map(to_sqlite_ts);

        let existing =
            sqlx::query("SELECT version, created_at FROM storage_profiles WHERE id = ?1")
                .bind(&profile.id)
                .fetch_optional(tx.conn())
                .await
                .map_err(map_sqlx_err)?;

        let (next_version, created_at_str, is_insert) = match (existing, expected_version) {
            (Some(row), Some(exp)) => {
                let current_ver: i64 = row.try_get("version").map_err(map_sqlx_err)?;
                if current_ver != exp {
                    return Err(CoreError::Conflict(format!(
                        "storage profile '{}' version mismatch (expected {}, found {})",
                        profile.id, exp, current_ver
                    )));
                }
                let created_at_str: String = row.try_get("created_at").map_err(map_sqlx_err)?;
                (current_ver.saturating_add(1), created_at_str, false)
            }
            (Some(row), None) => {
                let current_ver: i64 = row.try_get("version").map_err(map_sqlx_err)?;
                let created_at_str: String = row.try_get("created_at").map_err(map_sqlx_err)?;
                (current_ver.saturating_add(1), created_at_str, false)
            }
            (None, Some(exp)) if exp > 0 => {
                return Err(CoreError::NotFound(format!(
                    "storage profile '{}' (expected version {exp})",
                    profile.id
                )));
            }
            (None, _) => (
                profile.version.max(1),
                to_sqlite_ts(profile.created_at),
                true,
            ),
        };

        if profile.is_default_upload {
            clear_sqlite_default_for_tenant(tx.conn(), profile.tenant_id.as_deref()).await?;
        }

        if is_insert {
            sqlx::query(
                "INSERT INTO storage_profiles (
                    id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            )
            .bind(&profile.id)
            .bind(&profile.tenant_id)
            .bind(&profile.provider)
            .bind(&profile.config_json)
            .bind(&profile.encrypted_secrets_json)
            .bind(if profile.is_default_upload {
                1i64
            } else {
                0i64
            })
            .bind(if profile.enabled { 1i64 } else { 0i64 })
            .bind(next_version)
            .bind(&verified_ts)
            .bind(&created_at_str)
            .bind(&now_ts)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
        } else {
            sqlx::query(
                "UPDATE storage_profiles
                 SET tenant_id = ?2,
                     provider = ?3,
                     config_json = ?4,
                     encrypted_secrets_json = ?5,
                     is_default_upload = ?6,
                     enabled = ?7,
                     version = ?8,
                     last_verified_at = ?9,
                     updated_at = ?10
                 WHERE id = ?1",
            )
            .bind(&profile.id)
            .bind(&profile.tenant_id)
            .bind(&profile.provider)
            .bind(&profile.config_json)
            .bind(&profile.encrypted_secrets_json)
            .bind(if profile.is_default_upload {
                1i64
            } else {
                0i64
            })
            .bind(if profile.enabled { 1i64 } else { 0i64 })
            .bind(next_version)
            .bind(&verified_ts)
            .bind(&now_ts)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
        }

        let updated_row = sqlx::query(
            "SELECT id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
             FROM storage_profiles
             WHERE id = ?1",
        )
        .bind(&profile.id)
        .fetch_one(tx.conn())
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await?;
        row_to_storage_profile(&updated_row)
    }

    async fn set_default_storage_profile(
        &self,
        id: &str,
        tenant_id: Option<&str>,
    ) -> CoreResult<StorageProfileRecord> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let existing = sqlx::query(
            "SELECT id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
             FROM storage_profiles
             WHERE id = ?1",
        )
        .bind(id)
        .fetch_optional(tx.conn())
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("storage profile '{id}'")))?;

        let record = row_to_storage_profile(&existing)?;
        if record.tenant_id.as_deref() != tenant_id {
            return Err(CoreError::Forbidden(format!(
                "storage profile '{id}' does not belong to requested tenant scope"
            )));
        }

        clear_sqlite_default_for_tenant(tx.conn(), tenant_id).await?;
        let now_ts = to_sqlite_ts(Utc::now());
        sqlx::query(
            "UPDATE storage_profiles
             SET is_default_upload = 1,
                 version = version + 1,
                 updated_at = ?2
             WHERE id = ?1",
        )
        .bind(id)
        .bind(now_ts)
        .execute(tx.conn())
        .await
        .map_err(map_sqlx_err)?;

        let updated_row = sqlx::query(
            "SELECT id, tenant_id, provider, config_json, encrypted_secrets_json,
                    is_default_upload, enabled, version, last_verified_at, created_at, updated_at
             FROM storage_profiles
             WHERE id = ?1",
        )
        .bind(id)
        .fetch_one(tx.conn())
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await?;
        row_to_storage_profile(&updated_row)
    }

    async fn delete_storage_profile(&self, id: &str) -> CoreResult<bool> {
        let res = sqlx::query("DELETE FROM storage_profiles WHERE id = ?1")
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
             LIMIT ?1",
        )
        .bind(i64::from(limit.clamp(1, 200)))
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_deployment_manifest).collect()
    }

    async fn get_deployment_manifest(
        &self,
        version: i64,
    ) -> CoreResult<Option<DeploymentManifestRecord>> {
        let row = sqlx::query(
            "SELECT version, checksum_sha256, manifest_yaml, applied_by, applied_at, status
             FROM deployment_manifests
             WHERE version = ?1",
        )
        .bind(version)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_deployment_manifest).transpose()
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

        row.as_ref().map(row_to_deployment_manifest).transpose()
    }

    async fn save_deployment_manifest(
        &self,
        checksum_sha256: &str,
        manifest_yaml: &str,
        applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        sqlx::query(
            "UPDATE deployment_manifests SET status = 'superseded' WHERE status = 'active'",
        )
        .execute(tx.conn())
        .await
        .map_err(map_sqlx_err)?;

        let now_ts = to_sqlite_ts(Utc::now());
        let row = sqlx::query(
            "INSERT INTO deployment_manifests (
                checksum_sha256, manifest_yaml, applied_by, applied_at, status
            ) VALUES (?1, ?2, ?3, ?4, 'active')
            RETURNING version, checksum_sha256, manifest_yaml, applied_by, applied_at, status",
        )
        .bind(checksum_sha256)
        .bind(manifest_yaml)
        .bind(applied_by)
        .bind(&now_ts)
        .fetch_one(tx.conn())
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await?;
        row_to_deployment_manifest(&row)
    }

    async fn rollback_deployment_manifest(
        &self,
        version: i64,
        applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let target = sqlx::query(
            "SELECT checksum_sha256, manifest_yaml FROM deployment_manifests WHERE version = ?1",
        )
        .bind(version)
        .fetch_optional(tx.conn())
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| CoreError::NotFound(format!("deployment manifest version {version}")))?;

        let checksum: String = target.try_get("checksum_sha256").map_err(map_sqlx_err)?;
        let manifest_yaml: String = target.try_get("manifest_yaml").map_err(map_sqlx_err)?;

        sqlx::query(
            "UPDATE deployment_manifests SET status = 'superseded' WHERE status = 'active'",
        )
        .execute(tx.conn())
        .await
        .map_err(map_sqlx_err)?;

        let now_ts = to_sqlite_ts(Utc::now());
        let inserted = sqlx::query(
            "INSERT INTO deployment_manifests (
                checksum_sha256, manifest_yaml, applied_by, applied_at, status
            ) VALUES (?1, ?2, ?3, ?4, 'active')
            RETURNING version, checksum_sha256, manifest_yaml, applied_by, applied_at, status",
        )
        .bind(checksum)
        .bind(manifest_yaml)
        .bind(applied_by)
        .bind(&now_ts)
        .fetch_one(tx.conn())
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await?;
        row_to_deployment_manifest(&inserted)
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

        row.as_ref().map(row_to_runtime_policy).transpose()
    }

    async fn upsert_runtime_policy(
        &self,
        policy: &RuntimePolicySnapshot,
    ) -> CoreResult<RuntimePolicySnapshot> {
        let (media_json, auth_json, dispatch_json, extras_json) =
            serialize_runtime_policy_parts(policy)?;
        let now_ts = to_sqlite_ts(Utc::now());
        let row = sqlx::query(
            "INSERT INTO runtime_policies (
                id, media_json, auth_json, dispatch_json, extras_json, version, updated_at
            ) VALUES ('active', ?1, ?2, ?3, ?4, 1, ?5)
            ON CONFLICT(id) DO UPDATE SET
                media_json = excluded.media_json,
                auth_json = excluded.auth_json,
                dispatch_json = excluded.dispatch_json,
                extras_json = excluded.extras_json,
                version = runtime_policies.version + 1,
                updated_at = excluded.updated_at
            RETURNING media_json, auth_json, dispatch_json, extras_json, version, updated_at",
        )
        .bind(&media_json)
        .bind(&auth_json)
        .bind(&dispatch_json)
        .bind(&extras_json)
        .bind(&now_ts)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row_to_runtime_policy(&row)
    }

    async fn count_active_videos_by_storage(&self, storage_location: &str) -> CoreResult<u64> {
        let normalized = storage_location.trim().to_ascii_lowercase();
        if normalized.is_empty() {
            return Ok(0);
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
             FROM videos
             WHERE LOWER(storage_location) = ?1 AND status != 'deleted'",
        )
        .bind(&normalized)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        i64_to_u64(count, "active_video_count")
    }

    async fn get_admin_overview(&self, now: DateTime<Utc>) -> CoreResult<AdminOverviewSnapshot> {
        let now_ts = to_sqlite_ts(now);
        let expiry_cutoff_ts = to_sqlite_ts(upload_expiry_cutoff(now));

        let job_row = sqlx::query(
            "SELECT
                COUNT(CASE WHEN status IN ('pending', 'queued') THEN 1 END) AS queued,
                COUNT(CASE WHEN status IN ('leased', 'running') THEN 1 END) AS running,
                COUNT(CASE WHEN status IN ('dead', 'failed') THEN 1 END) AS failed,
                COUNT(CASE WHEN status = 'completed' THEN 1 END) AS completed,
                COUNT(CASE WHEN status = 'cancelled' THEN 1 END) AS cancelled,
                COUNT(CASE
                    WHEN status IN ('leased', 'running')
                     AND lease_expires_at IS NOT NULL
                     AND lease_expires_at > ?1
                    THEN 1
                END) AS active_leases,
                COUNT(CASE
                    WHEN status IN ('leased', 'running')
                     AND lease_expires_at IS NOT NULL
                     AND lease_expires_at <= ?1
                    THEN 1
                END) AS zombie_leases,
                MIN(CASE WHEN status IN ('pending', 'queued') THEN created_at END) AS oldest_queued_created_at
             FROM jobs",
        )
        .bind(&now_ts)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let oldest_queued_raw: Option<String> = job_row
            .try_get("oldest_queued_created_at")
            .map_err(map_sqlx_err)?;
        let oldest_queued_created_at = oldest_queued_raw
            .as_deref()
            .map(|raw| from_sqlite_ts(raw, "oldest_queued_created_at"))
            .transpose()?;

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
                COUNT(CASE
                    WHEN u.completed = 0 AND v.status = 'uploading'
                     AND NOT (
                         u.updated_at < ?1
                         AND (u.in_flight_token IS NULL OR u.in_flight_expires_at <= ?2)
                     )
                    THEN 1
                END) AS active_sessions,
                COUNT(CASE
                    WHEN u.completed = 0 AND v.status = 'uploading'
                     AND u.updated_at < ?1
                     AND (u.in_flight_token IS NULL OR u.in_flight_expires_at <= ?2)
                    THEN 1
                END) AS expired_uncleaned
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id",
        )
        .bind(&expiry_cutoff_ts)
        .bind(&now_ts)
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
                COUNT(CASE WHEN status != 'deleted' THEN 1 END) AS total,
                COUNT(CASE WHEN status = 'ready' THEN 1 END) AS ready,
                COUNT(CASE WHEN status = 'processing' THEN 1 END) AS processing,
                COUNT(CASE WHEN status = 'failed' THEN 1 END) AS failed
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
        let stale_worker_cutoff = to_sqlite_ts(now - chrono::Duration::seconds(90));
        let online_workers = i64_to_u64(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM worker_heartbeats WHERE last_heartbeat_at >= ?1",
            )
            .bind(&stale_worker_cutoff)
            .fetch_one(&self.pool)
            .await
            .map_err(map_sqlx_err)?,
            "online_workers",
        )?;
        let del_row = sqlx::query(
            "SELECT
                COUNT(CASE WHEN status IN ('pending', 'processing', 'failed') THEN 1 END) AS pending,
                COUNT(CASE WHEN status = 'dead_letter' THEN 1 END) AS dead_letter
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
                COUNT(CASE WHEN status = 'pending' THEN 1 END) AS pending,
                COUNT(CASE WHEN status = 'dead_letter' THEN 1 END) AS failed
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
            database_backend: "sqlite".to_string(),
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
        let now_ts = to_sqlite_ts(now);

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
             WHERE (?1 IS NULL
                OR (?1 = 'queued' AND j.status IN ('pending', 'queued'))
                OR (?1 = 'running' AND j.status IN ('leased', 'running'))
                OR (?1 = 'zombie' AND j.status IN ('leased', 'running') AND j.lease_expires_at IS NOT NULL AND j.lease_expires_at <= ?3)
                OR (?1 = 'failed' AND j.status IN ('dead', 'failed'))
                OR (?1 = 'completed' AND j.status = 'completed')
                OR (?1 = 'cancelled' AND j.status = 'cancelled'))
             ORDER BY j.created_at DESC, j.id DESC
             LIMIT ?2",
        )
        .bind(canonical_filter)
        .bind(clamped_limit)
        .bind(&now_ts)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter()
            .map(|r| row_to_admin_job_record(r, now))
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
             WHERE j.video_id = ?1
             ORDER BY j.created_at DESC, j.id DESC
             LIMIT ?2",
        )
        .bind(video_id)
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter()
            .map(|r| row_to_admin_job_record(r, now))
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
             WHERE j.id = ?1
             LIMIT 1",
        )
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref()
            .map(|r| row_to_admin_job_record(r, now))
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
        let now_ts = to_sqlite_ts(now);
        let mut tx = ImmediateTx::begin(&self.pool).await?;

        let res = async {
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
                 WHERE j.id = ?1",
            )
            .bind(job_id)
            .fetch_optional(tx.conn())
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

            let new_dispatch_gen: i64 = sqlx::query_scalar(
                "UPDATE jobs
                 SET status = 'pending',
                     attempts = 0,
                     claimed_by = NULL,
                     lease_expires_at = NULL,
                     next_run_at = ?1,
                     last_error = NULL,
                     dispatch_generation = dispatch_generation + 1,
                     updated_at = ?1
                 WHERE id = ?2
                   AND (
                       status IN ('dead', 'failed', 'cancelled')
                       OR (status IN ('pending', 'queued') AND (claimed_by IS NULL OR TRIM(claimed_by) = ''))
                   )
                 RETURNING dispatch_generation",
            )
            .bind(&now_ts)
            .bind(job_id)
            .fetch_optional(tx.conn())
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
                     updated_at = ?1
                 WHERE id = ?2 AND status NOT IN ('deleted', 'deleting', 'ready')",
            )
            .bind(&now_ts)
            .bind(&video_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let max_attempts_raw: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
            let job_kind: String = row.try_get("job_kind").map_err(map_sqlx_err)?;
            let parent_job_id: Option<String> = row.try_get("parent_job_id").map_err(map_sqlx_err)?;
            let chunk_index_raw: Option<i64> = row.try_get("chunk_index").map_err(map_sqlx_err)?;
            let chunk_index = chunk_index_raw
                .map(|v| i64_to_u32(v, "chunk_index"))
                .transpose()?;
            let created_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;

            Ok(AdminJobRecord {
                job_id: job_id.to_string(),
                video_id,
                status: "queued".to_string(),
                attempt: 0,
                max_attempts: i64_to_u32(max_attempts_raw, "max_attempts")?,
                claimed_by: None,
                lease_expires_at: None,
                last_error: None,
                stage_detail: Some("queued_for_retry".to_string()),
                progress_pct: 0,
                created_at: from_sqlite_ts(&created_raw, "created_at")?,
                updated_at: now,
                is_lease_expired: false,
                job_kind,
                parent_job_id,
                chunk_index,
                dispatch_generation: i64_to_u32(new_dispatch_gen, "dispatch_generation")?,
            })
        }
        .await;

        match res {
            Ok(record) => {
                tx.commit().await?;
                Ok(record)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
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
        let now_ts = to_sqlite_ts(now);
        let mut tx = ImmediateTx::begin(&self.pool).await?;

        let res = async {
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
                 WHERE j.id = ?1",
            )
            .bind(job_id)
            .fetch_optional(tx.conn())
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
                     updated_at = ?1
                 WHERE id = ?2 AND status IN ('pending', 'queued', 'leased', 'running')",
            )
            .bind(&now_ts)
            .bind(job_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if updated_job.rows_affected() != 1 {
                return Err(CoreError::Conflict(format!(
                    "job '{job_id}' state changed concurrently during cancel"
                )));
            }

            let video_status: String = row.try_get("video_status").map_err(map_sqlx_err)?;
            let mut stage_detail: Option<String> =
                row.try_get("stage_detail").map_err(map_sqlx_err)?;
            if matches!(video_status.as_str(), "queued" | "processing") {
                sqlx::query(
                    "UPDATE videos
                     SET status = 'failed',
                         stage_detail = 'cancelled',
                         error_message = 'job cancelled by admin',
                         updated_at = ?1
                     WHERE id = ?2 AND status IN ('queued', 'processing')",
                )
                .bind(&now_ts)
                .bind(&video_id)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
                stage_detail = Some("cancelled".to_string());
            }

            let attempts_raw: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
            let max_attempts_raw: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
            let claimed_by: Option<String> = row.try_get("claimed_by").map_err(map_sqlx_err)?;
            let progress_raw: i64 = row.try_get("progress_pct").map_err(map_sqlx_err)?;
            let existing_error: Option<String> = row.try_get("last_error").map_err(map_sqlx_err)?;
            let job_kind: String = row.try_get("job_kind").map_err(map_sqlx_err)?;
            let parent_job_id: Option<String> =
                row.try_get("parent_job_id").map_err(map_sqlx_err)?;
            let chunk_index_raw: Option<i64> = row.try_get("chunk_index").map_err(map_sqlx_err)?;
            let chunk_index = chunk_index_raw
                .map(|v| i64_to_u32(v, "chunk_index"))
                .transpose()?;
            let dispatch_gen_raw: i64 = row.try_get("dispatch_generation").map_err(map_sqlx_err)?;
            let created_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;

            Ok(AdminJobRecord {
                job_id: job_id.to_string(),
                video_id,
                status: "cancelled".to_string(),
                attempt: i64_to_u32(attempts_raw, "attempts")?,
                max_attempts: i64_to_u32(max_attempts_raw, "max_attempts")?,
                claimed_by,
                lease_expires_at: None,
                last_error: existing_error.or_else(|| Some("cancelled by admin".to_string())),
                stage_detail,
                progress_pct: i64_to_u8(progress_raw, "progress_pct")?,
                created_at: from_sqlite_ts(&created_raw, "created_at")?,
                updated_at: now,
                is_lease_expired: false,
                job_kind,
                parent_job_id,
                chunk_index,
                dispatch_generation: i64_to_u32(dispatch_gen_raw, "dispatch_generation")?,
            })
        }
        .await;

        match res {
            Ok(record) => {
                tx.commit().await?;
                Ok(record)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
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

        rows.iter().map(row_to_api_key).collect()
    }

    async fn create_api_key(&self, record: &ApiKeyRecord) -> CoreResult<()> {
        let roles_json = serialize_roles_json(&record.roles)?;
        let created_at = to_sqlite_ts(record.created_at);
        let expires_at = record.expires_at.map(to_sqlite_ts);
        let revoked_at = record.revoked_at.map(to_sqlite_ts);
        let last_used_at = record.last_used_at.map(to_sqlite_ts);

        sqlx::query(
            "INSERT INTO api_keys (
                id, name, key_prefix, key_hash, roles_json, tenant_id, created_by,
                created_at, expires_at, revoked_at, last_used_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        )
        .bind(&record.id)
        .bind(&record.name)
        .bind(&record.key_prefix)
        .bind(&record.key_hash_hex)
        .bind(&roles_json)
        .bind(&record.tenant_id)
        .bind(&record.created_by)
        .bind(&created_at)
        .bind(&expires_at)
        .bind(&revoked_at)
        .bind(&last_used_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn revoke_api_key(&self, id: &str, now: DateTime<Utc>) -> CoreResult<bool> {
        let now_ts = to_sqlite_ts(now);
        let res =
            sqlx::query("UPDATE api_keys SET revoked_at = ?1 WHERE id = ?2 AND revoked_at IS NULL")
                .bind(&now_ts)
                .bind(id)
                .execute(&self.pool)
                .await
                .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn touch_api_key_last_used(&self, id: &str, now: DateTime<Utc>) -> CoreResult<()> {
        let now_ts = to_sqlite_ts(now);
        sqlx::query("UPDATE api_keys SET last_used_at = ?1 WHERE id = ?2")
            .bind(&now_ts)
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
        row.as_ref().map(row_to_auth_policy_state).transpose()
    }

    async fn upsert_auth_policy_state(
        &self,
        policy: &AuthPolicyState,
    ) -> CoreResult<AuthPolicyState> {
        let policy_json = serialize_auth_policy_json(policy)?;
        let now_ts = to_sqlite_ts(Utc::now());
        let row = sqlx::query(
            "INSERT INTO auth_policy_state (
                id, policy_json, encrypted_secrets_json, version, updated_at
            ) VALUES ('active', ?1, ?2, 1, ?3)
            ON CONFLICT(id) DO UPDATE SET
                policy_json = excluded.policy_json,
                encrypted_secrets_json = COALESCE(excluded.encrypted_secrets_json, auth_policy_state.encrypted_secrets_json),
                version = auth_policy_state.version + 1,
                updated_at = excluded.updated_at
            RETURNING policy_json, encrypted_secrets_json, version, updated_at",
        )
        .bind(&policy_json)
        .bind(&policy.encrypted_secrets_json)
        .bind(&now_ts)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        row_to_auth_policy_state(&row)
    }

    async fn save_upload_resumption_meta(&self, meta: &UploadResumptionMeta) -> CoreResult<()> {
        let last_activity_ts = to_sqlite_ts(meta.last_activity_at);
        let expires_ts = to_sqlite_ts(meta.expires_at);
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
             SET tenant_id = ?1,
                 upload_fingerprint = ?2,
                 upload_strategy = ?3,
                 multipart_upload_id = ?4,
                 last_activity_at = ?5,
                 expires_at = ?6
             WHERE id = ?7",
        )
        .bind(tenant_clean)
        .bind(fp_clean)
        .bind(meta.upload_strategy.trim())
        .bind(meta.multipart_upload_id.as_deref())
        .bind(&last_activity_ts)
        .bind(&expires_ts)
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
             WHERE id = ?1",
        )
        .bind(upload_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        row.as_ref().map(row_to_upload_resumption_meta).transpose()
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
        let now_ts = to_sqlite_ts(now);

        let row = sqlx::query(
            "SELECT
                u.id, u.video_id, u.target_key, u.storage_upload_id, u.total_bytes,
                u.received_bytes, u.completed, u.created_at, u.updated_at
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id
             WHERE COALESCE(u.tenant_id, '') = ?1
               AND u.upload_fingerprint = ?2
               AND u.total_bytes = ?3
               AND u.completed = 0
               AND v.status = 'uploading'
               AND (u.expires_at IS NULL OR u.expires_at > ?4)
             ORDER BY COALESCE(u.last_activity_at, u.updated_at) DESC, u.created_at DESC, u.id DESC
             LIMIT 1",
        )
        .bind(tenant_norm)
        .bind(fp)
        .bind(total_i64)
        .bind(&now_ts)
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
        let activity_ts = to_sqlite_ts(last_activity_at);
        let expires_ts = to_sqlite_ts(expires_at);
        sqlx::query(
            "UPDATE upload_sessions
             SET last_activity_at = ?1,
                 expires_at = ?2
             WHERE id = ?3",
        )
        .bind(&activity_ts)
        .bind(&expires_ts)
        .bind(upload_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn upsert_multipart_part(&self, part: &UploadPartRecord) -> CoreResult<()> {
        let now_ts = to_sqlite_ts(Utc::now());
        let part_num = i64::from(part.part_number);
        let offset_i64 = u64_to_i64(part.offset_start, "offset_start")?;
        let size_i64 = u64_to_i64(part.size_bytes, "size_bytes")?;

        sqlx::query(
            "INSERT INTO upload_parts (upload_id, part_number, storage_key, offset_start, size_bytes, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(upload_id, part_number) DO UPDATE SET
                 storage_key = excluded.storage_key,
                 offset_start = excluded.offset_start,
                 size_bytes = excluded.size_bytes",
        )
        .bind(&part.upload_id)
        .bind(part_num)
        .bind(&part.storage_key)
        .bind(offset_i64)
        .bind(size_i64)
        .bind(&now_ts)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        Ok(())
    }

    async fn upsert_multipart_parts_batch(&self, parts: &[UploadPartRecord]) -> CoreResult<()> {
        if parts.is_empty() {
            return Ok(());
        }
        let now_ts = to_sqlite_ts(Utc::now());
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            for part in parts {
                let part_num = i64::from(part.part_number);
                let offset_i64 = u64_to_i64(part.offset_start, "offset_start")?;
                let size_i64 = u64_to_i64(part.size_bytes, "size_bytes")?;
                sqlx::query(
                    "INSERT INTO upload_parts (upload_id, part_number, storage_key, offset_start, size_bytes, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(upload_id, part_number) DO UPDATE SET
                         storage_key = excluded.storage_key,
                         offset_start = excluded.offset_start,
                         size_bytes = excluded.size_bytes",
                )
                .bind(&part.upload_id)
                .bind(part_num)
                .bind(&part.storage_key)
                .bind(offset_i64)
                .bind(size_i64)
                .bind(&now_ts)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
            }
            Ok::<(), CoreError>(())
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

    async fn enqueue_video_deletion(&self, job: &DeletionJobRecord) -> CoreResult<()> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let status: Option<String> = sqlx::query_scalar(
                "SELECT status FROM videos WHERE id = ?1",
            )
            .bind(&job.video_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let Some(status) = status else {
                return Err(CoreError::NotFound(format!("video '{}'", job.video_id)));
            };
            if status == "deleted" {
                return Err(CoreError::NotFound(format!("video '{}'", job.video_id)));
            }

            let created_ts = to_sqlite_ts(job.created_at);
            let updated_ts = to_sqlite_ts(job.updated_at);
            let next_retry_ts = to_sqlite_ts(job.next_retry_at);
            let reclaimed_i64 = u64_to_i64(job.reclaimed_bytes, "reclaimed_bytes")?;
            let attempts_i64 = i64::from(job.attempts);

            let active_row = sqlx::query(
                "SELECT status, tenant_id FROM videos WHERE id = ?1",
            )
            .bind(&job.video_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            if let Some(ar) = active_row {
                let vstatus: String = ar.try_get("status").map_err(map_sqlx_err)?;
                let vtenant: Option<String> = ar.try_get("tenant_id").map_err(map_sqlx_err)?;
                if !matches!(vstatus.as_str(), "deleting" | "deleted") {
                    let src_b: i64 = sqlx::query_scalar(
                        "SELECT COALESCE(
                            (SELECT CASE WHEN COALESCE(total_bytes, 0) > COALESCE(received_bytes, 0)
                                         THEN COALESCE(total_bytes, 0)
                                         ELSE COALESCE(received_bytes, 0)
                                    END
                             FROM upload_sessions WHERE video_id = ?1 ORDER BY created_at DESC LIMIT 1), 0)",
                    )
                    .bind(&job.video_id)
                    .fetch_one(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;
                    let rend_b: i64 = sqlx::query_scalar(
                        "SELECT COALESCE(SUM(COALESCE(size_bytes, 0)), 0) FROM renditions WHERE video_id = ?1",
                    )
                    .bind(&job.video_id)
                    .fetch_one(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;
                    let freed = src_b.saturating_add(rend_b);
                    if freed > 0 {
                        let scoped = vtenant
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        adjust_tenant_storage_sqlite_tx(
                            tx.conn(),
                            scoped,
                            -freed,
                            None,
                            &updated_ts,
                        )
                        .await?;
                    }
                }
            }

            sqlx::query(
                "UPDATE videos
                 SET status = 'deleting',
                     updated_at = ?1
                 WHERE id = ?2 AND status NOT IN ('deleted', 'deleting')",
            )
            .bind(&updated_ts)
            .bind(&job.video_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            sqlx::query(
                "UPDATE webhook_outbox
                 SET status = 'dead_letter',
                     lease_token = NULL,
                     last_error = COALESCE(last_error, 'video deleted'),
                     updated_at = ?1
                 WHERE video_id = ?2 AND status = 'pending'",
            )
            .bind(&updated_ts)
            .bind(&job.video_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            sqlx::query(
                "UPDATE jobs
                 SET status = 'cancelled',
                     claimed_by = NULL,
                     lease_expires_at = NULL,
                     last_error = COALESCE(last_error, 'video deleted'),
                     updated_at = ?1
                 WHERE video_id = ?2 AND status IN ('pending', 'queued', 'leased', 'running')",
            )
            .bind(&updated_ts)
            .bind(&job.video_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            sqlx::query(
                "INSERT INTO deletion_jobs (
                    id, video_id, tenant_id, storage_location, upload_id, multipart_upload_id,
                    status, attempts, next_retry_at, last_error, reclaimed_bytes, created_at, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                 ON CONFLICT(video_id) DO NOTHING",
            )
            .bind(&job.id)
            .bind(&job.video_id)
            .bind(job.tenant_id.as_deref())
            .bind(&job.storage_location)
            .bind(job.upload_id.as_deref())
            .bind(job.multipart_upload_id.as_deref())
            .bind(job.status.as_str())
            .bind(attempts_i64)
            .bind(&next_retry_ts)
            .bind(job.last_error.as_deref())
            .bind(reclaimed_i64)
            .bind(&created_ts)
            .bind(&updated_ts)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            Ok(())
        }
        .await;

        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn claim_next_deletion_job(
        &self,
        now: DateTime<Utc>,
    ) -> CoreResult<Option<DeletionJobRecord>> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let now_ts = to_sqlite_ts(now);
            let stale_ts = to_sqlite_ts(now - chrono::Duration::seconds(300));
            let candidate_id: Option<String> = sqlx::query_scalar(
                "SELECT id
                 FROM deletion_jobs
                 WHERE (status IN ('pending', 'failed') AND next_retry_at <= ?1)
                    OR (status = 'processing' AND updated_at <= ?2)
                 ORDER BY next_retry_at ASC, created_at ASC, id ASC
                 LIMIT 1",
            )
            .bind(&now_ts)
            .bind(&stale_ts)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            let Some(job_id) = candidate_id else {
                return Ok(None);
            };

            let row = sqlx::query(
                "UPDATE deletion_jobs
                 SET status = 'processing',
                     attempts = attempts + 1,
                     updated_at = ?1
                 WHERE id = ?2
                 RETURNING id, video_id, tenant_id, storage_location, upload_id, multipart_upload_id,
                           status, attempts, next_retry_at, last_error, reclaimed_bytes, created_at, updated_at",
            )
            .bind(&now_ts)
            .bind(&job_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            row.as_ref().map(row_to_deletion_job).transpose()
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

    async fn complete_deletion_job(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let ts = to_sqlite_ts(finished_at);
            let reclaimed_i64 = u64_to_i64(reclaimed_bytes, "reclaimed_bytes")?;

            let res = sqlx::query(
                "UPDATE deletion_jobs
                 SET status = 'completed',
                     reclaimed_bytes = ?1,
                     last_error = NULL,
                     updated_at = ?2
                 WHERE id = ?3 AND status NOT IN ('completed', 'dead_letter')",
            )
            .bind(reclaimed_i64)
            .bind(&ts)
            .bind(job_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if res.rows_affected() == 1 {
                sqlx::query(
                    "UPDATE videos
                     SET status = 'deleted',
                         updated_at = ?1
                     WHERE id = ?2",
                )
                .bind(&ts)
                .bind(video_id)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
            }

            Ok(())
        }
        .await;

        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn complete_deletion_job_fenced(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        expected_attempts: u32,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let ts = to_sqlite_ts(finished_at);
            let reclaimed_i64 = u64_to_i64(reclaimed_bytes, "reclaimed_bytes")?;
            let expected_i64 = i64::from(expected_attempts);

            let updated = sqlx::query(
                "UPDATE deletion_jobs
                 SET status = 'completed',
                     reclaimed_bytes = ?1,
                     last_error = NULL,
                     updated_at = ?2
                 WHERE id = ?3 AND status = 'processing' AND attempts = ?4",
            )
            .bind(reclaimed_i64)
            .bind(&ts)
            .bind(job_id)
            .bind(expected_i64)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            if updated.rows_affected() != 1 {
                return Err(CoreError::Conflict(format!(
                    "deletion job '{job_id}' attempt {expected_attempts} lease expired or state changed"
                )));
            }

            sqlx::query(
                "UPDATE videos
                 SET status = 'deleted',
                     updated_at = ?1
                 WHERE id = ?2",
            )
            .bind(&ts)
            .bind(video_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            Ok(())
        }
        .await;

        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn fail_deletion_job(
        &self,
        job_id: &str,
        error: &str,
        next_retry_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        let next_retry_ts = to_sqlite_ts(next_retry_at);
        let updated_ts = to_sqlite_ts(updated_at);
        sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'failed',
                 last_error = ?1,
                 next_retry_at = ?2,
                 updated_at = ?3
             WHERE id = ?4 AND status NOT IN ('completed', 'dead_letter')",
        )
        .bind(error)
        .bind(&next_retry_ts)
        .bind(&updated_ts)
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
        let next_retry_ts = to_sqlite_ts(next_retry_at);
        let updated_ts = to_sqlite_ts(updated_at);
        let expected_i64 = i64::from(expected_attempts);
        let updated = sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'failed',
                 last_error = ?1,
                 next_retry_at = ?2,
                 updated_at = ?3
             WHERE id = ?4 AND status = 'processing' AND attempts = ?5",
        )
        .bind(error)
        .bind(&next_retry_ts)
        .bind(&updated_ts)
        .bind(job_id)
        .bind(expected_i64)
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
        let updated_ts = to_sqlite_ts(updated_at);
        sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'dead_letter',
                 last_error = ?1,
                 updated_at = ?2
             WHERE id = ?3 AND status NOT IN ('completed', 'dead_letter')",
        )
        .bind(error)
        .bind(&updated_ts)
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
        let updated_ts = to_sqlite_ts(updated_at);
        let expected_i64 = i64::from(expected_attempts);
        let updated = sqlx::query(
            "UPDATE deletion_jobs
             SET status = 'dead_letter',
                 last_error = ?1,
                 updated_at = ?2
             WHERE id = ?3 AND status = 'processing' AND attempts = ?4",
        )
        .bind(error)
        .bind(&updated_ts)
        .bind(job_id)
        .bind(expected_i64)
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
        let cutoff_ts = to_sqlite_ts(cutoff);
        let now_ts = to_sqlite_ts(now);
        sqlx::query_scalar(
            "SELECT u.id
             FROM upload_sessions u
             INNER JOIN videos v ON v.id = u.video_id
             WHERE u.completed = 0
               AND v.status = 'uploading'
               AND (
                   (u.expires_at IS NOT NULL AND u.expires_at > ?1)
                   OR (u.expires_at IS NULL AND COALESCE(u.last_activity_at, u.updated_at) >= ?2)
               )
             ORDER BY u.id ASC
             LIMIT ?3",
        )
        .bind(&now_ts)
        .bind(&cutoff_ts)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)
    }

    async fn upsert_worker_heartbeat(&self, worker: &AdminWorkerRecord) -> CoreResult<()> {
        let last_hb_ts = to_sqlite_ts(worker.last_heartbeat_at);
        let started_ts = to_sqlite_ts(worker.started_at);
        let active_jobs = i64::from(worker.active_jobs);
        let max_jobs = i64::from(worker.max_concurrent_jobs);
        let free_bytes = u64_to_i64(worker.free_staging_bytes, "free_staging_bytes")?;
        let total_bytes = u64_to_i64(worker.total_staging_bytes, "total_staging_bytes")?;

        sqlx::query(
            "INSERT INTO worker_heartbeats (
                worker_id, hostname, server_mode, executor_kind, accel,
                active_jobs, max_concurrent_jobs, free_staging_bytes, total_staging_bytes,
                last_heartbeat_at, started_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?10)
            ON CONFLICT(worker_id) DO UPDATE SET
                hostname = excluded.hostname,
                server_mode = excluded.server_mode,
                executor_kind = excluded.executor_kind,
                accel = excluded.accel,
                active_jobs = excluded.active_jobs,
                max_concurrent_jobs = excluded.max_concurrent_jobs,
                free_staging_bytes = excluded.free_staging_bytes,
                total_staging_bytes = excluded.total_staging_bytes,
                last_heartbeat_at = excluded.last_heartbeat_at,
                updated_at = excluded.updated_at",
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
        .bind(&last_hb_ts)
        .bind(&started_ts)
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
             LIMIT ?1",
        )
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let stale_threshold = stale_after_secs.max(1);
        rows.iter()
            .map(|row| row_to_admin_worker_record(row, now, stale_threshold))
            .collect()
    }

    async fn append_execution_log(&self, entry: &ExecutionLogEntry) -> CoreResult<()> {
        let id = if entry.id.trim().is_empty() {
            new_id()
        } else {
            entry.id.clone()
        };
        let occurred_ts = to_sqlite_ts(entry.occurred_at);
        let level = normalize_log_level(&entry.level);
        sqlx::query(
            "INSERT INTO execution_logs (
                id, occurred_at, level, component, target,
                video_id, job_id, upload_id, worker_id, stage, message, details_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        )
        .bind(&id)
        .bind(&occurred_ts)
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
             WHERE (?1 IS NULL OR video_id = ?1)
               AND (?2 IS NULL OR job_id = ?2)
               AND (?3 IS NULL OR upload_id = ?3)
               AND (?4 IS NULL OR worker_id = ?4)
               AND (?5 IS NULL OR level = ?5)
             ORDER BY occurred_at DESC, id DESC
             LIMIT ?6",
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

        rows.iter().map(row_to_execution_log).collect()
    }

    async fn prune_execution_logs(&self, cutoff: DateTime<Utc>) -> CoreResult<u64> {
        let cutoff_ts = to_sqlite_ts(cutoff);
        let mut total_deleted = 0u64;
        loop {
            let res = sqlx::query(
                "DELETE FROM execution_logs
                 WHERE id IN (
                     SELECT id FROM execution_logs WHERE occurred_at < ?1 LIMIT 5000
                 )",
            )
            .bind(&cutoff_ts)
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
        let updated_ts = to_sqlite_ts(updated_at);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let existing: Option<String> =
                sqlx::query_scalar("SELECT stage_timings_json FROM videos WHERE id = ?1")
                    .bind(video_id)
                    .fetch_optional(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;
            let Some(existing_json) = existing else {
                return Ok(());
            };
            let merged = merge_stage_timing_json(&existing_json, stage, duration_ms)?;
            sqlx::query("UPDATE videos SET stage_timings_json = ?1, updated_at = ?2 WHERE id = ?3")
                .bind(&merged)
                .bind(&updated_ts)
                .bind(video_id)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
            Ok(())
        }
        .await;
        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn get_video_stage_timings(&self, video_id: &str) -> CoreResult<String> {
        let raw: Option<String> =
            sqlx::query_scalar("SELECT stage_timings_json FROM videos WHERE id = ?1")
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
        let pct_i64 = i64::from(progress_pct.min(100));
        let now_ts = to_sqlite_ts(now);
        let expires_ts = to_sqlite_ts(expires_at);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let updated = sqlx::query(
                "UPDATE upload_sessions
                 SET received_bytes = MIN(total_bytes, MAX(received_bytes, ?1)),
                     last_activity_at = ?2,
                     expires_at = ?3,
                     updated_at = ?2
                 WHERE id = ?4 AND completed = 0",
            )
            .bind(received_i64)
            .bind(&now_ts)
            .bind(&expires_ts)
            .bind(upload_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if updated.rows_affected() == 1 {
                sqlx::query(
                    "UPDATE videos
                     SET progress_pct = MAX(COALESCE(progress_pct, 0), ?1),
                         stage_detail = COALESCE(?2, stage_detail),
                         updated_at = ?3
                     WHERE id = (SELECT video_id FROM upload_sessions WHERE id = ?4)
                       AND status = 'uploading'",
                )
                .bind(pct_i64)
                .bind(stage_detail)
                .bind(&now_ts)
                .bind(upload_id)
                .execute(tx.conn())
                .await
                .map_err(map_sqlx_err)?;
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn list_admin_uploads(
        &self,
        status_filter: Option<&str>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> CoreResult<Vec<AdminUploadRecord>> {
        let clamped_limit = i64::from(limit.clamp(1, 200));
        let filter = normalize_admin_upload_status_filter(status_filter);
        let now_ts = to_sqlite_ts(now);
        let stale_cutoff_ts = to_sqlite_ts(now - chrono::Duration::seconds(120));
        let expiry_cutoff_ts = to_sqlite_ts(upload_expiry_cutoff(now));

        let rows = sqlx::query(
            "SELECT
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
                (SELECT COUNT(*) FROM upload_parts p WHERE p.upload_id = u.id) AS parts_completed,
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
                    ?1 IS NULL
                 OR (?1 = 'completed' AND u.completed != 0)
                 OR (?1 = 'expired' AND u.completed = 0 AND (
                      (u.expires_at IS NOT NULL AND u.expires_at <= ?3)
                      OR (u.expires_at IS NULL AND COALESCE(u.last_activity_at, u.updated_at) <= ?5)
                    ))
                 OR (?1 = 'stalled' AND u.completed = 0 AND NOT (
                      (u.expires_at IS NOT NULL AND u.expires_at <= ?3)
                      OR (u.expires_at IS NULL AND COALESCE(u.last_activity_at, u.updated_at) <= ?5)
                    ) AND COALESCE(u.last_activity_at, u.updated_at) <= ?4)
                 OR (?1 = 'active' AND u.completed = 0 AND NOT (
                      (u.expires_at IS NOT NULL AND u.expires_at <= ?3)
                      OR (u.expires_at IS NULL AND COALESCE(u.last_activity_at, u.updated_at) <= ?5)
                    ) AND COALESCE(u.last_activity_at, u.updated_at) > ?4)
               )
             ORDER BY u.updated_at DESC, u.id DESC
             LIMIT ?2",
        )
        .bind(filter)
        .bind(clamped_limit)
        .bind(&now_ts)
        .bind(&stale_cutoff_ts)
        .bind(&expiry_cutoff_ts)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter()
            .map(|row| row_to_admin_upload_record(row, now))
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
             WHERE ((?1 IS NULL AND status != 'deleted') OR (?1 IS NOT NULL AND status = ?1))
             ORDER BY created_at DESC, id DESC
             LIMIT ?2",
        )
        .bind(normalized_filter)
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_admin_video_record).collect()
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
             WHERE (?1 IS NULL OR status = ?1)
             ORDER BY updated_at DESC, id DESC
             LIMIT ?2",
        )
        .bind(filter)
        .bind(clamped_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_deletion_job).collect()
    }

    async fn retry_admin_deletion(
        &self,
        deletion_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<DeletionJobRecord> {
        let now_ts = to_sqlite_ts(now);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM deletion_jobs WHERE id = ?1")
                    .bind(deletion_id)
                    .fetch_optional(tx.conn())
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
                     next_retry_at = ?1,
                     last_error = NULL,
                     updated_at = ?1
                 WHERE id = ?2
                 RETURNING id, video_id, tenant_id, storage_location, upload_id, multipart_upload_id,
                           status, attempts, next_retry_at, last_error, reclaimed_bytes, created_at, updated_at",
            )
            .bind(&now_ts)
            .bind(deletion_id)
            .fetch_one(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            row_to_deletion_job(&row)
        }
        .await;
        match res {
            Ok(rec) => {
                tx.commit().await?;
                Ok(rec)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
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
             WHERE (?1 IS NULL OR status = ?1)
             ORDER BY created_at DESC, id DESC
             LIMIT ?2",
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
        let now_ts = to_sqlite_ts(now);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = ?1")
                    .bind(outbox_id)
                    .fetch_optional(tx.conn())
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
                     next_attempt_at = ?1,
                     lease_token = NULL,
                     last_error = NULL,
                     updated_at = ?1
                 WHERE id = ?2
                 RETURNING id, video_id, event_type, target_url, payload_json, status,
                           attempts, max_attempts, next_attempt_at, lease_token, last_error,
                           created_at, updated_at",
            )
            .bind(&now_ts)
            .bind(outbox_id)
            .fetch_one(tx.conn())
            .await
            .map_err(map_sqlx_err)?;
            row_to_webhook_outbox(&row)
        }
        .await;
        match res {
            Ok(rec) => {
                tx.commit().await?;
                Ok(rec)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn force_fail_exhausted_video(
        &self,
        video_id: &str,
        error_message: &str,
        updated_at: DateTime<Utc>,
        outbox: Option<&WebhookOutboxEntry>,
    ) -> CoreResult<()> {
        let updated_ts = to_sqlite_ts(updated_at);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let updated = sqlx::query(
                "UPDATE videos
                 SET status = 'failed',
                     error_message = ?1,
                     stage_detail = 'dead_letter_lease_expired',
                     updated_at = ?2
                 WHERE id = ?3 AND status NOT IN ('deleted', 'deleting', 'ready')",
            )
            .bind(error_message)
            .bind(&updated_ts)
            .bind(video_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if updated.rows_affected() == 1 {
                if let Some(entry) = outbox {
                    let exists: Option<i64> = sqlx::query_scalar(
                        "SELECT 1 FROM webhook_outbox
                         WHERE video_id = ?1 AND event_type = ?2
                         LIMIT 1",
                    )
                    .bind(&entry.video_id)
                    .bind(&entry.event_type)
                    .fetch_optional(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;
                    if exists.is_none() {
                        insert_webhook_outbox_sqlite(tx.conn(), entry).await?;
                    }
                }
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => tx.commit().await,
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn try_acquire_maintenance_leader(
        &self,
        lock_key: i64,
    ) -> CoreResult<Option<Box<dyn MaintenanceLockGuard>>> {
        let now = Utc::now();
        let now_ts = to_sqlite_ts(now);
        let expires_ts = to_sqlite_ts(now + chrono::Duration::seconds(MAINTENANCE_LEASE_SECS));
        let holder_id = new_id();
        let res = sqlx::query(
            "INSERT INTO maintenance_leases (lock_key, holder_id, lease_expires_at, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(lock_key) DO UPDATE SET
                 holder_id = excluded.holder_id,
                 lease_expires_at = excluded.lease_expires_at,
                 updated_at = excluded.updated_at
             WHERE maintenance_leases.lease_expires_at <= ?4",
        )
        .bind(lock_key)
        .bind(&holder_id)
        .bind(&expires_ts)
        .bind(&now_ts)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        if res.rows_affected() == 1 {
            Ok(Some(Box::new(SqliteMaintenanceLock {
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
        get_tenant_quota_sqlite_tx(&mut conn, &tid).await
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

        rows.iter().map(row_to_tenant_quota_sqlite).collect()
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
            .map(|v| {
                i32::try_from(v).map(i64::from).map_err(|_| {
                    CoreError::Validation(format!(
                        "max_concurrent_uploads value {v} exceeds i32::MAX"
                    ))
                })
            })
            .transpose()?;
        let max_jobs = policy
            .max_active_jobs
            .map(|v| {
                i32::try_from(v).map(i64::from).map_err(|_| {
                    CoreError::Validation(format!("max_active_jobs value {v} exceeds i32::MAX"))
                })
            })
            .transpose()?;
        let max_duration = policy
            .max_video_duration_secs
            .map(|v| u64_to_i64(v, "max_video_duration_secs"))
            .transpose()?;
        let max_pixels = policy
            .max_source_pixels
            .map(|v| u64_to_i64(v, "max_source_pixels"))
            .transpose()?;
        let updated_ts = to_sqlite_ts(policy.updated_at);

        sqlx::query(
            "INSERT INTO tenant_quotas (
                tenant_id, max_storage_bytes, max_concurrent_uploads, max_active_jobs,
                max_video_duration_secs, max_source_pixels, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(tenant_id) DO UPDATE SET
                max_storage_bytes = excluded.max_storage_bytes,
                max_concurrent_uploads = excluded.max_concurrent_uploads,
                max_active_jobs = excluded.max_active_jobs,
                max_video_duration_secs = excluded.max_video_duration_secs,
                max_source_pixels = excluded.max_source_pixels,
                updated_at = excluded.updated_at",
        )
        .bind(&tid)
        .bind(max_storage)
        .bind(max_uploads)
        .bind(max_jobs)
        .bind(max_duration)
        .bind(max_pixels)
        .bind(&updated_ts)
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
        let res = sqlx::query("DELETE FROM tenant_quotas WHERE tenant_id = ?1")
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
        get_tenant_usage_sqlite_tx(&mut conn, scoped, Utc::now()).await
    }

    async fn check_and_reserve_tenant_quota(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: Option<&IdempotencyRecord>,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        validate_create_video_inputs(asset, upload)?;

        let now = Utc::now();
        let now_ts = to_sqlite_ts(now);
        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            if let Some(idem) = idempotency {
                let existing_row = sqlx::query(
                    "SELECT tenant_scope, idempotency_key, request_hash, response_status, response_body, created_at, expires_at
                     FROM idempotency_keys
                     WHERE tenant_scope = ?1 AND idempotency_key = ?2",
                )
                .bind(&idem.tenant_scope)
                .bind(&idem.idempotency_key)
                .fetch_optional(tx.conn())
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
                        return Ok(Some(existing));
                    }
                    sqlx::query(
                        "DELETE FROM idempotency_keys WHERE tenant_scope = ?1 AND idempotency_key = ?2",
                    )
                    .bind(&idem.tenant_scope)
                    .bind(&idem.idempotency_key)
                    .execute(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;
                }
            }

            let scoped_tenant = asset
                .tenant_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let additional_bytes = upload.total_bytes.max(upload.received_bytes);
            let policy_opt =
                resolve_effective_tenant_quota_sqlite_tx(tx.conn(), scoped_tenant).await?;
            let max_storage_bytes = policy_opt.as_ref().and_then(|p| p.max_storage_bytes);
            adjust_tenant_storage_sqlite_tx(
                tx.conn(),
                scoped_tenant,
                i64::try_from(additional_bytes).unwrap_or(i64::MAX),
                max_storage_bytes,
                &now_ts,
            )
            .await?;
            if let Some(policy) = policy_opt {
                let mut usage = get_tenant_usage_sqlite_tx(tx.conn(), scoped_tenant, now).await?;
                usage.used_storage_bytes =
                    get_counter_storage_bytes_sqlite_tx(tx.conn(), scoped_tenant)
                        .await?
                        .saturating_sub(additional_bytes);
                let additional_uploads =
                    u32::from(asset.status == VideoStatus::Uploading && !upload.completed);
                check_tenant_quota_admission(
                    &policy,
                    &usage,
                    additional_bytes,
                    additional_uploads,
                )?;
            }

            insert_video_and_upload_tx(tx.conn(), asset, upload).await?;
            if let Some(idem) = idempotency {
                upsert_idempotency_record_tx(tx.conn(), idem, &now_ts).await?;
            }
            Ok(None)
        }
        .await;

        match res {
            Ok(replay) => {
                tx.commit().await?;
                if replay.is_none() {
                    debug!(video_id = %asset.id, upload_id = %upload.id, "created video and upload session");
                }
                Ok(replay)
            }
            Err(err) => {
                tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn reconcile_tenant_usage_counters(&self, now: DateTime<Utc>) -> CoreResult<()> {
        let now_ts = to_sqlite_ts(now);
        let mut tenants: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT tid FROM (
                SELECT tenant_id AS tid FROM tenant_usage_counters
                UNION
                SELECT COALESCE(NULLIF(TRIM(tenant_id), ''), '*') AS tid
                FROM videos
                WHERE status NOT IN ('deleting', 'deleted')
             ) ORDER BY tid ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;
        if !tenants.iter().any(|t| t == "*") {
            tenants.insert(0, "*".to_string());
        }

        for batch in tenants.chunks(25) {
            let mut tx = ImmediateTx::begin(&self.pool).await?;
            let res = async {
                for tenant_label in batch {
                    sqlx::query(
                        "WITH target_videos AS (
                            SELECT id FROM videos v
                            WHERE ((?1 = '*' AND (v.tenant_id IS NULL OR TRIM(v.tenant_id) = '')) OR v.tenant_id = ?1)
                              AND v.status NOT IN ('deleting', 'deleted')
                         ),
                         latest_uploads AS (
                            SELECT video_id, upload_bytes FROM (
                                SELECT u.video_id,
                                       CASE WHEN COALESCE(u.total_bytes, 0) > COALESCE(u.received_bytes, 0)
                                            THEN COALESCE(u.total_bytes, 0)
                                            ELSE COALESCE(u.received_bytes, 0)
                                       END AS upload_bytes,
                                       ROW_NUMBER() OVER (
                                           PARTITION BY u.video_id
                                           ORDER BY u.created_at DESC, u.rowid DESC
                                       ) AS rn
                                FROM upload_sessions u
                                INNER JOIN target_videos tv ON tv.id = u.video_id
                            ) WHERE rn = 1
                         ),
                         rendition_totals AS (
                            SELECT r.video_id, SUM(COALESCE(r.size_bytes, 0)) AS rendition_bytes
                            FROM renditions r
                            INNER JOIN target_videos tv ON tv.id = r.video_id
                            GROUP BY r.video_id
                         )
                         INSERT INTO tenant_usage_counters (tenant_id, used_storage_bytes, updated_at)
                         SELECT
                            ?1,
                            COALESCE((SELECT SUM(upload_bytes) FROM latest_uploads), 0)
                            + COALESCE((SELECT SUM(rendition_bytes) FROM rendition_totals), 0),
                            ?2
                         ON CONFLICT(tenant_id) DO UPDATE SET
                            used_storage_bytes = excluded.used_storage_bytes,
                            updated_at = excluded.updated_at",
                    )
                    .bind(tenant_label)
                    .bind(&now_ts)
                    .execute(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;
                }
                Ok::<(), CoreError>(())
            }
            .await;
            match res {
                Ok(()) => tx.commit().await?,
                Err(err) => {
                    tx.rollback().await;
                    return Err(err);
                }
            }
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
        let mut validated_stages = Vec::with_capacity(input.stage_timings_ms.len());
        for (stage, elapsed_ms) in input.stage_timings_ms {
            let trimmed = stage.trim();
            if !trimmed.is_empty() {
                let valid = validate_stage_key(trimmed)?;
                validated_stages.push((valid, *elapsed_ms));
            }
        }

        let hls_master_key = StorageKeys::cmaf_master_hls(input.video_id)?;
        let dash_manifest_key = if input.has_dash {
            Some(StorageKeys::cmaf_manifest_dash(input.video_id)?)
        } else {
            None
        };
        let poster_key = StorageKeys::poster_thumbnail(input.video_id)?;
        let enc_trimmed = input.encryption_mode.trim().to_ascii_lowercase();
        let mode_val = if enc_trimmed.is_empty() {
            "none".to_string()
        } else {
            enc_trimmed
        };
        let now_ts = to_sqlite_ts(Utc::now());

        let mut tx = ImmediateTx::begin(&self.pool).await?;
        let res = async {
            let job_row = sqlx::query(
                "SELECT status, claimed_by, attempts, dispatch_generation FROM jobs WHERE id = ?1",
            )
            .bind(input.job_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?
            .ok_or_else(|| CoreError::NotFound(format!("job '{}'", input.job_id)))?;
            let job_status: String = job_row.try_get("status").map_err(map_sqlx_err)?;
            let claimed_by: Option<String> = job_row.try_get("claimed_by").map_err(map_sqlx_err)?;
            let attempts: i64 = job_row.try_get("attempts").map_err(map_sqlx_err)?;
            let dispatch_generation: i64 = job_row
                .try_get("dispatch_generation")
                .map_err(map_sqlx_err)?;
            let generation_mismatch = input
                .expected_dispatch_generation
                .is_some_and(|exp| dispatch_generation != i64::from(exp));
            if !(job_status.eq_ignore_ascii_case("leased")
                || job_status.eq_ignore_ascii_case("running"))
                || claimed_by.as_deref().map(str::trim) != Some(input.worker_id)
                || attempts != i64::from(input.attempt)
                || generation_mismatch
            {
                return Err(CoreError::Conflict(format!(
                    "stale job lease for '{}': status='{}', claimed_by={claimed_by:?}, attempt={attempts}, dispatch_generation={dispatch_generation}",
                    input.job_id, job_status
                )));
            }

            let vrow = sqlx::query(
                "SELECT tenant_id, status, stage_timings_json FROM videos WHERE id = ?1",
            )
            .bind(input.video_id)
            .fetch_optional(tx.conn())
            .await
            .map_err(map_sqlx_err)?
            .ok_or_else(|| CoreError::NotFound(format!("video '{}'", input.video_id)))?;

            let tenant_id: Option<String> = vrow.try_get("tenant_id").map_err(map_sqlx_err)?;
            let vstatus_str: String = vrow.try_get("status").map_err(map_sqlx_err)?;
            let current = VideoStatus::from_str(&vstatus_str)?;
            current.transition_to(VideoStatus::Ready)?;
            let mut merged_timings: String =
                vrow.try_get("stage_timings_json").map_err(map_sqlx_err)?;
            for (stage, elapsed_ms) in validated_stages {
                merged_timings = merge_stage_timing_json(&merged_timings, stage, elapsed_ms)?;
            }

            if !input.renditions.is_empty() {
                let old_rend_bytes: i64 = sqlx::query_scalar(
                    "SELECT COALESCE(SUM(COALESCE(size_bytes, 0)), 0) FROM renditions WHERE video_id = ?1",
                )
                .bind(input.video_id)
                .fetch_one(tx.conn())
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
                    let scoped = tenant_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    adjust_tenant_storage_sqlite_tx(tx.conn(), scoped, delta, None, &now_ts)
                        .await?;
                }

                sqlx::query("DELETE FROM renditions WHERE video_id = ?1")
                    .bind(input.video_id)
                    .execute(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;

                for rendition in input.renditions {
                    let size_bytes = rendition
                        .size_bytes
                        .map(|bytes| u64_to_i64(bytes, "size_bytes"))
                        .transpose()?;
                    sqlx::query(
                        "INSERT INTO renditions (
                            id, video_id, profile_name, codec, audio_codec, width, height,
                            bitrate_kbps, audio_kbps, playlist_key, size_bytes, created_at
                        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                    )
                    .bind(&rendition.id)
                    .bind(&rendition.video_id)
                    .bind(&rendition.profile_name)
                    .bind(rendition.codec.as_str())
                    .bind(rendition.audio_codec.map(|c| c.as_str()))
                    .bind(i64::from(rendition.width))
                    .bind(i64::from(rendition.height))
                    .bind(i64::from(rendition.bitrate_kbps))
                    .bind(rendition.audio_kbps.map(i64::from))
                    .bind(&rendition.playlist_key)
                    .bind(size_bytes)
                    .bind(to_sqlite_ts(rendition.created_at))
                    .execute(tx.conn())
                    .await
                    .map_err(map_sqlx_err)?;
                }
            }

            sqlx::query(
                "UPDATE videos
                 SET duration_secs = ?1,
                     source_width = ?2,
                     source_height = ?3,
                     has_dash = ?4,
                     hls_master_key = ?5,
                     dash_manifest_key = ?6,
                     poster_key = ?7,
                     encryption_mode = ?8,
                     storyboard_key = CASE WHEN ?9 = 1 THEN ?10 ELSE storyboard_key END,
                     stage_timings_json = ?11,
                     status = 'ready',
                     progress_pct = 100,
                     stage_detail = 'ready',
                     error_message = NULL,
                     updated_at = ?12
                 WHERE id = ?13",
            )
            .bind(input.duration_secs)
            .bind(i64::from(input.source_width))
            .bind(i64::from(input.source_height))
            .bind(bool_to_i64(input.has_dash))
            .bind(&hls_master_key)
            .bind(&dash_manifest_key)
            .bind(&poster_key)
            .bind(&mode_val)
            .bind(bool_to_i64(input.storyboard_vtt_key.is_some()))
            .bind(input.storyboard_vtt_key)
            .bind(&merged_timings)
            .bind(&now_ts)
            .bind(input.video_id)
            .execute(tx.conn())
            .await
            .map_err(map_sqlx_err)?;

            if let Some(entry) = input.outbox_entry {
                insert_webhook_outbox_tx(tx.conn(), entry).await?;
            }
            Ok::<(), CoreError>(())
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
}

async fn ensure_tenant_counter_sqlite_tx(
    conn: &mut SqliteConnection,
    scoped: Option<&str>,
    now_ts: &str,
) -> CoreResult<String> {
    let label = scoped
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
        .unwrap_or("*")
        .to_string();
    let exists: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM tenant_usage_counters WHERE tenant_id = ?1 LIMIT 1",
    )
    .bind(&label)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;
    if exists.is_some() {
        return Ok(label);
    }

    sqlx::query(
        "WITH target_videos AS (
            SELECT id FROM videos v
            WHERE ((?1 = '*' AND (v.tenant_id IS NULL OR TRIM(v.tenant_id) = '')) OR v.tenant_id = ?1)
              AND v.status NOT IN ('deleting', 'deleted')
         ),
         latest_uploads AS (
            SELECT video_id, upload_bytes FROM (
                SELECT u.video_id,
                       CASE WHEN COALESCE(u.total_bytes, 0) > COALESCE(u.received_bytes, 0)
                            THEN COALESCE(u.total_bytes, 0)
                            ELSE COALESCE(u.received_bytes, 0)
                       END AS upload_bytes,
                       ROW_NUMBER() OVER (
                           PARTITION BY u.video_id
                           ORDER BY u.created_at DESC, u.rowid DESC
                       ) AS rn
                FROM upload_sessions u
                INNER JOIN target_videos tv ON tv.id = u.video_id
            ) WHERE rn = 1
         ),
         rendition_totals AS (
            SELECT r.video_id, SUM(COALESCE(r.size_bytes, 0)) AS rendition_bytes
            FROM renditions r
            INNER JOIN target_videos tv ON tv.id = r.video_id
            GROUP BY r.video_id
         )
         INSERT OR IGNORE INTO tenant_usage_counters (tenant_id, used_storage_bytes, updated_at)
         SELECT
            ?1,
            COALESCE((SELECT SUM(upload_bytes) FROM latest_uploads), 0)
            + COALESCE((SELECT SUM(rendition_bytes) FROM rendition_totals), 0),
            ?2",
    )
    .bind(&label)
    .bind(now_ts)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(label)
}

async fn get_counter_storage_bytes_sqlite_tx(
    conn: &mut SqliteConnection,
    scoped: Option<&str>,
) -> CoreResult<u64> {
    let label = scoped
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
        .unwrap_or("*");
    let v: Option<i64> = sqlx::query_scalar(
        "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = ?1",
    )
    .bind(label)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(v.unwrap_or(0).max(0) as u64)
}

async fn adjust_tenant_storage_sqlite_tx(
    conn: &mut SqliteConnection,
    scoped: Option<&str>,
    delta_bytes: i64,
    max_storage_bytes: Option<u64>,
    now_ts: &str,
) -> CoreResult<()> {
    let label = ensure_tenant_counter_sqlite_tx(conn, scoped, now_ts).await?;
    if delta_bytes > 0 {
        if let Some(max_bytes) = max_storage_bytes {
            let max_i64 = i64::try_from(max_bytes).unwrap_or(i64::MAX);
            let updated: Option<i64> = sqlx::query_scalar(
                "UPDATE tenant_usage_counters
                 SET used_storage_bytes = used_storage_bytes + ?1,
                     updated_at = ?2
                 WHERE tenant_id = ?3
                   AND used_storage_bytes + ?1 <= ?4
                 RETURNING used_storage_bytes",
            )
            .bind(delta_bytes)
            .bind(now_ts)
            .bind(&label)
            .bind(max_i64)
            .fetch_optional(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;
            if updated.is_none() {
                let current = get_counter_storage_bytes_sqlite_tx(conn, scoped).await?;
                let projected = current.saturating_add(delta_bytes as u64);
                return Err(CoreError::QuotaExceeded(format!(
                    "tenant '{label}' storage usage ({current} + {delta_bytes} = {projected} bytes) exceeds max_storage_bytes ({max_bytes} bytes)"
                )));
            }
        } else {
            sqlx::query(
                "UPDATE tenant_usage_counters
                 SET used_storage_bytes = used_storage_bytes + ?1,
                     updated_at = ?2
                 WHERE tenant_id = ?3",
            )
            .bind(delta_bytes)
            .bind(now_ts)
            .bind(&label)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;
        }
    } else if delta_bytes < 0 {
        sqlx::query(
            "UPDATE tenant_usage_counters
             SET used_storage_bytes = MAX(0, used_storage_bytes + ?1),
                 updated_at = ?2
             WHERE tenant_id = ?3",
        )
        .bind(delta_bytes)
        .bind(now_ts)
        .bind(&label)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx_err)?;
    } else {
        if let Some(max_bytes) = max_storage_bytes {
            let current = get_counter_storage_bytes_sqlite_tx(conn, scoped).await?;
            if current > max_bytes {
                return Err(CoreError::QuotaExceeded(format!(
                    "tenant '{label}' storage usage ({current} + 0 = {current} bytes) exceeds max_storage_bytes ({max_bytes} bytes)"
                )));
            }
        }
    }
    Ok(())
}

pub(crate) fn check_tenant_quota_admission(
    policy: &TenantQuotaPolicy,
    usage: &TenantUsageSummary,
    additional_bytes: u64,
    additional_uploads: u32,
) -> CoreResult<()> {
    if let Some(max_uploads) = policy.max_concurrent_uploads {
        if usage.active_uploads.saturating_add(additional_uploads) > max_uploads {
            return Err(CoreError::QuotaExceeded(format!(
                "tenant '{}' active uploads ({}) + {} exceeds max_concurrent_uploads ({max_uploads})",
                usage.tenant_id, usage.active_uploads, additional_uploads
            )));
        }
    }
    if let Some(max_jobs) = policy.max_active_jobs {
        if usage.active_jobs >= max_jobs {
            return Err(CoreError::QuotaExceeded(format!(
                "tenant '{}' active jobs ({}) reached max_active_jobs ({max_jobs})",
                usage.tenant_id, usage.active_jobs
            )));
        }
    }
    if let Some(max_bytes) = policy.max_storage_bytes {
        let projected = usage.used_storage_bytes.saturating_add(additional_bytes);
        if projected > max_bytes {
            return Err(CoreError::QuotaExceeded(format!(
                "tenant '{}' storage usage ({} + {} = {} bytes) exceeds max_storage_bytes ({max_bytes} bytes)",
                usage.tenant_id, usage.used_storage_bytes, additional_bytes, projected
            )));
        }
    }
    Ok(())
}

fn row_to_tenant_quota_sqlite(row: &SqliteRow) -> CoreResult<TenantQuotaPolicy> {
    let max_storage: Option<i64> = row.try_get("max_storage_bytes").map_err(map_sqlx_err)?;
    let max_uploads: Option<i64> = row
        .try_get("max_concurrent_uploads")
        .map_err(map_sqlx_err)?;
    let max_jobs: Option<i64> = row.try_get("max_active_jobs").map_err(map_sqlx_err)?;
    let max_duration: Option<i64> = row
        .try_get("max_video_duration_secs")
        .map_err(map_sqlx_err)?;
    let max_pixels: Option<i64> = row.try_get("max_source_pixels").map_err(map_sqlx_err)?;
    let updated_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;

    Ok(TenantQuotaPolicy {
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        max_storage_bytes: max_storage
            .map(|v| i64_to_u64(v, "max_storage_bytes"))
            .transpose()?,
        max_concurrent_uploads: max_uploads
            .map(|v| i64_to_u32(v, "max_concurrent_uploads"))
            .transpose()?,
        max_active_jobs: max_jobs
            .map(|v| i64_to_u32(v, "max_active_jobs"))
            .transpose()?,
        max_video_duration_secs: max_duration
            .map(|v| i64_to_u64(v, "max_video_duration_secs"))
            .transpose()?,
        max_source_pixels: max_pixels
            .map(|v| i64_to_u64(v, "max_source_pixels"))
            .transpose()?,
        updated_at: from_sqlite_ts(&updated_raw, "updated_at")?,
    })
}

async fn get_tenant_quota_sqlite_tx(
    conn: &mut SqliteConnection,
    tenant_id: &str,
) -> CoreResult<Option<TenantQuotaPolicy>> {
    let row = sqlx::query(
        "SELECT tenant_id, max_storage_bytes, max_concurrent_uploads, max_active_jobs,
                max_video_duration_secs, max_source_pixels, updated_at
         FROM tenant_quotas
         WHERE tenant_id = ?1",
    )
    .bind(tenant_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;

    row.as_ref().map(row_to_tenant_quota_sqlite).transpose()
}

async fn resolve_effective_tenant_quota_sqlite_tx(
    conn: &mut SqliteConnection,
    tenant_id: Option<&str>,
) -> CoreResult<Option<TenantQuotaPolicy>> {
    if let Some(tid) = tenant_id.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(specific) = get_tenant_quota_sqlite_tx(conn, tid).await? {
            return Ok(Some(specific));
        }
    }
    get_tenant_quota_sqlite_tx(conn, "*").await
}

/// Checks whether `tenant_id` is below its effective `max_active_jobs` quota inside an active SQLite transaction.
pub async fn check_tenant_active_jobs_quota_sqlite_tx(
    conn: &mut SqliteConnection,
    tenant_id: Option<&str>,
) -> CoreResult<()> {
    let scoped = tenant_id
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*");
    let Some(policy) = resolve_effective_tenant_quota_sqlite_tx(conn, scoped).await? else {
        return Ok(());
    };
    let Some(max_jobs) = policy.max_active_jobs else {
        return Ok(());
    };
    let label = scoped.unwrap_or("*");
    let active_jobs_i64: i64 = if let Some(tid) = scoped {
        sqlx::query_scalar(
            "SELECT COUNT(DISTINCT j.video_id)
             FROM jobs j
             INNER JOIN videos v ON v.id = j.video_id
             WHERE v.tenant_id = ?1
               AND v.status IN ('queued', 'processing')
               AND j.status IN ('pending', 'leased')",
        )
        .bind(tid)
        .fetch_one(&mut *conn)
        .await
        .map_err(map_sqlx_err)?
    } else {
        sqlx::query_scalar(
            "SELECT COUNT(DISTINCT j.video_id)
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
    let active_jobs = i64_to_u32(active_jobs_i64, "active_jobs")?;
    if active_jobs >= max_jobs {
        return Err(CoreError::QuotaExceeded(format!(
            "tenant '{label}' active jobs ({active_jobs}) reached max_active_jobs ({max_jobs})"
        )));
    }
    Ok(())
}

async fn get_tenant_usage_sqlite_tx(
    conn: &mut SqliteConnection,
    tenant_id: Option<&str>,
    now: DateTime<Utc>,
) -> CoreResult<TenantUsageSummary> {
    let now_ts = to_sqlite_ts(now);
    let scoped = tenant_id
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*");
    let label = scoped.unwrap_or("*").to_string();

    let (source_bytes, rendition_bytes, active_uploads, active_jobs): (i64, i64, i64, i64) =
        if let Some(tid) = scoped {
            let sb: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(
                    CASE WHEN COALESCE(u.total_bytes, 0) > COALESCE(u.received_bytes, 0)
                         THEN COALESCE(u.total_bytes, 0)
                         ELSE COALESCE(u.received_bytes, 0)
                    END
                ), 0)
                 FROM videos v
                 LEFT JOIN upload_sessions u ON u.video_id = v.id
                 WHERE v.tenant_id = ?1
                   AND v.status NOT IN ('deleting', 'deleted')",
            )
            .bind(tid)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let rb: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(COALESCE(r.size_bytes, 0)), 0)
                 FROM videos v
                 INNER JOIN renditions r ON r.video_id = v.id
                 WHERE v.tenant_id = ?1
                   AND v.status NOT IN ('deleting', 'deleted')",
            )
            .bind(tid)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let au: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)
                 FROM upload_sessions u
                 INNER JOIN videos v ON v.id = u.video_id
                 WHERE v.tenant_id = ?1
                   AND v.status = 'uploading'
                   AND u.completed = 0
                   AND (u.expires_at IS NULL OR u.expires_at > ?2)",
            )
            .bind(tid)
            .bind(&now_ts)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let aj: i64 = sqlx::query_scalar(
                "SELECT COUNT(DISTINCT j.video_id)
                 FROM jobs j
                 INNER JOIN videos v ON v.id = j.video_id
                 WHERE v.tenant_id = ?1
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
                    CASE WHEN COALESCE(u.total_bytes, 0) > COALESCE(u.received_bytes, 0)
                         THEN COALESCE(u.total_bytes, 0)
                         ELSE COALESCE(u.received_bytes, 0)
                    END
                ), 0)
                 FROM videos v
                 LEFT JOIN upload_sessions u ON u.video_id = v.id
                 WHERE v.tenant_id IS NULL
                   AND v.status NOT IN ('deleting', 'deleted')",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let rb: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(COALESCE(r.size_bytes, 0)), 0)
                 FROM videos v
                 INNER JOIN renditions r ON r.video_id = v.id
                 WHERE v.tenant_id IS NULL
                   AND v.status NOT IN ('deleting', 'deleted')",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let au: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)
                 FROM upload_sessions u
                 INNER JOIN videos v ON v.id = u.video_id
                 WHERE v.tenant_id IS NULL
                   AND v.status = 'uploading'
                   AND u.completed = 0
                   AND (u.expires_at IS NULL OR u.expires_at > ?1)",
            )
            .bind(&now_ts)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err)?;

            let aj: i64 = sqlx::query_scalar(
                "SELECT COUNT(DISTINCT j.video_id)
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
        active_uploads: i64_to_u32(active_uploads, "active_uploads")?,
        active_jobs: i64_to_u32(active_jobs, "active_jobs")?,
    })
}

pub(crate) const MAINTENANCE_LEASE_SECS: i64 = 60;

struct SqliteMaintenanceLock {
    pool: SqlitePool,
    lock_key: i64,
    holder_id: String,
}

#[async_trait]
impl MaintenanceLockGuard for SqliteMaintenanceLock {
    async fn release(self: Box<Self>) {
        let _ =
            sqlx::query("DELETE FROM maintenance_leases WHERE lock_key = ?1 AND holder_id = ?2")
                .bind(self.lock_key)
                .bind(&self.holder_id)
                .execute(&self.pool)
                .await;
    }
}

pub(crate) const DEFAULT_ADMIN_UPLOAD_EXPIRY_SECS: i64 = 86_400;

pub(crate) fn upload_expiry_cutoff(now: DateTime<Utc>) -> DateTime<Utc> {
    now - chrono::Duration::seconds(DEFAULT_ADMIN_UPLOAD_EXPIRY_SECS)
}

pub(crate) fn compute_oldest_queued_age_secs(
    now: DateTime<Utc>,
    oldest_created_at: Option<DateTime<Utc>>,
) -> Option<u64> {
    oldest_created_at.map(|created| {
        let secs = now.signed_duration_since(created).num_seconds();
        u64::try_from(secs.max(0)).unwrap_or(0)
    })
}

pub(crate) fn normalize_admin_job_status(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "pending" | "queued" => "queued".to_string(),
        "leased" | "running" => "running".to_string(),
        "dead" | "failed" => "failed".to_string(),
        "completed" => "completed".to_string(),
        "cancelled" | "canceled" => "cancelled".to_string(),
        other => other.to_string(),
    }
}

pub(crate) fn parse_admin_job_status_filter(raw: Option<&str>) -> CoreResult<Option<&'static str>> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    match trimmed.to_ascii_lowercase().as_str() {
        "pending" | "queued" => Ok(Some("queued")),
        "leased" | "running" => Ok(Some("running")),
        "zombie" | "expired" => Ok(Some("zombie")),
        "dead" | "failed" => Ok(Some("failed")),
        "completed" => Ok(Some("completed")),
        "cancelled" | "canceled" => Ok(Some("cancelled")),
        other => Err(CoreError::Validation(format!(
            "unsupported job status filter '{other}'"
        ))),
    }
}

pub(crate) fn validate_admin_job_retry_preconditions(
    job_id: &str,
    job_status: &str,
    claimed_by: Option<&str>,
    video_id: &str,
    video_status: &str,
) -> CoreResult<()> {
    if matches!(video_status, "deleted" | "deleting" | "ready") {
        return Err(CoreError::Conflict(format!(
            "cannot retry job '{job_id}' because parent video '{video_id}' is '{video_status}'"
        )));
    }
    if matches!(job_status, "dead" | "failed" | "cancelled") {
        return Ok(());
    }
    let unclaimed = claimed_by
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none();
    if matches!(job_status, "pending" | "queued") && unclaimed {
        return Ok(());
    }
    Err(CoreError::Conflict(format!(
        "job '{job_id}' cannot be retried from status '{}'",
        normalize_admin_job_status(job_status)
    )))
}

pub(crate) fn validate_admin_job_cancel_preconditions(
    job_id: &str,
    job_status: &str,
) -> CoreResult<()> {
    if matches!(job_status, "pending" | "queued" | "leased" | "running") {
        return Ok(());
    }
    Err(CoreError::Conflict(format!(
        "job '{job_id}' cannot be cancelled from status '{}'",
        normalize_admin_job_status(job_status)
    )))
}

fn row_to_admin_job_record(row: &SqliteRow, now: DateTime<Utc>) -> CoreResult<AdminJobRecord> {
    let raw_status: String = row.try_get("status").map_err(map_sqlx_err)?;
    let attempts_raw: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let max_attempts_raw: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
    let lease_expires_raw: Option<String> =
        row.try_get("lease_expires_at").map_err(map_sqlx_err)?;
    let progress_raw: i64 = row.try_get("progress_pct").map_err(map_sqlx_err)?;
    let created_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;

    let status = normalize_admin_job_status(&raw_status);
    let lease_expires_at = lease_expires_raw
        .as_deref()
        .map(|raw| from_sqlite_ts(raw, "lease_expires_at"))
        .transpose()?;
    let is_lease_expired = is_lease_expired_at(&status, lease_expires_at, now);
    let job_kind: String = row.try_get("job_kind").map_err(map_sqlx_err)?;
    let parent_job_id: Option<String> = row.try_get("parent_job_id").map_err(map_sqlx_err)?;
    let chunk_index_raw: Option<i64> = row.try_get("chunk_index").map_err(map_sqlx_err)?;
    let chunk_index = chunk_index_raw
        .map(|v| i64_to_u32(v, "chunk_index"))
        .transpose()?;
    let dispatch_gen_raw: i64 = row.try_get("dispatch_generation").map_err(map_sqlx_err)?;

    Ok(AdminJobRecord {
        job_id: row.try_get("job_id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        status,
        attempt: i64_to_u32(attempts_raw, "attempts")?,
        max_attempts: i64_to_u32(max_attempts_raw, "max_attempts")?,
        claimed_by: row.try_get("claimed_by").map_err(map_sqlx_err)?,
        lease_expires_at,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        stage_detail: row.try_get("stage_detail").map_err(map_sqlx_err)?,
        progress_pct: i64_to_u8(progress_raw, "progress_pct")?,
        created_at: from_sqlite_ts(&created_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_raw, "updated_at")?,
        is_lease_expired,
        job_kind,
        parent_job_id,
        chunk_index,
        dispatch_generation: i64_to_u32(dispatch_gen_raw, "dispatch_generation")?,
    })
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
struct RuntimePolicyExtrasJson {
    pub retention: stream_core::RetentionPolicySpec,
    pub abr_player: stream_core::AbrPlayerPolicySpec,
    pub security: stream_core::SecurityPolicySpec,
    pub observability: stream_core::ObservabilitySpec,
    pub edge_delivery: stream_core::EdgeDeliveryPolicySpec,
}

pub(crate) fn serialize_runtime_policy_parts(
    policy: &RuntimePolicySnapshot,
) -> CoreResult<(String, String, String, String)> {
    let redacted = policy.redacted();
    let media_json = serde_json::to_string(&redacted.media).map_err(|err| {
        CoreError::External(format!("failed to serialize runtime media policy: {err}"))
    })?;
    let auth_json = serde_json::to_string(&redacted.auth).map_err(|err| {
        CoreError::External(format!("failed to serialize runtime auth policy: {err}"))
    })?;
    let dispatch_json = serde_json::to_string(&redacted.dispatch).map_err(|err| {
        CoreError::External(format!(
            "failed to serialize runtime dispatch policy: {err}"
        ))
    })?;
    let extras = RuntimePolicyExtrasJson {
        retention: redacted.retention,
        abr_player: redacted.abr_player,
        security: redacted.security,
        observability: redacted.observability,
        edge_delivery: redacted.edge_delivery,
    };
    let extras_json = serde_json::to_string(&extras).map_err(|err| {
        CoreError::External(format!("failed to serialize runtime extras policy: {err}"))
    })?;
    Ok((media_json, auth_json, dispatch_json, extras_json))
}

pub(crate) fn deserialize_runtime_policy_parts(
    media_json: &str,
    auth_json: &str,
    dispatch_json: &str,
    extras_json: Option<&str>,
    version: i64,
    updated_at: DateTime<Utc>,
) -> CoreResult<RuntimePolicySnapshot> {
    let media: MediaDefaultsSpec = serde_json::from_str(media_json).map_err(|err| {
        CoreError::Database(format!("invalid runtime_policies.media_json: {err}"))
    })?;
    let auth: AuthIdpAttachmentSpec = serde_json::from_str(auth_json)
        .map_err(|err| CoreError::Database(format!("invalid runtime_policies.auth_json: {err}")))?;
    let dispatch: DispatchPolicySpec = serde_json::from_str(dispatch_json).map_err(|err| {
        CoreError::Database(format!("invalid runtime_policies.dispatch_json: {err}"))
    })?;
    let extras: RuntimePolicyExtrasJson = match extras_json.map(str::trim).filter(|s| !s.is_empty())
    {
        Some(raw) => serde_json::from_str(raw).map_err(|err| {
            CoreError::Database(format!("invalid runtime_policies.extras_json: {err}"))
        })?,
        None => RuntimePolicyExtrasJson::default(),
    };
    Ok(RuntimePolicySnapshot {
        media,
        auth,
        dispatch,
        retention: extras.retention,
        abr_player: extras.abr_player,
        security: extras.security,
        observability: extras.observability,
        edge_delivery: extras.edge_delivery,
        version,
        updated_at,
    })
}

fn row_to_runtime_policy(row: &SqliteRow) -> CoreResult<RuntimePolicySnapshot> {
    let media_json: String = row.try_get("media_json").map_err(map_sqlx_err)?;
    let auth_json: String = row.try_get("auth_json").map_err(map_sqlx_err)?;
    let dispatch_json: String = row.try_get("dispatch_json").map_err(map_sqlx_err)?;
    let extras_json: Option<String> = row.try_get("extras_json").ok();
    let version: i64 = row.try_get("version").map_err(map_sqlx_err)?;
    let updated_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;
    deserialize_runtime_policy_parts(
        &media_json,
        &auth_json,
        &dispatch_json,
        extras_json.as_deref(),
        version,
        from_sqlite_ts(&updated_raw, "updated_at")?,
    )
}

fn row_to_deployment_manifest(row: &SqliteRow) -> CoreResult<DeploymentManifestRecord> {
    let applied_raw: String = row.try_get("applied_at").map_err(map_sqlx_err)?;
    Ok(DeploymentManifestRecord {
        version: row.try_get("version").map_err(map_sqlx_err)?,
        checksum_sha256: row.try_get("checksum_sha256").map_err(map_sqlx_err)?,
        manifest_yaml: row.try_get("manifest_yaml").map_err(map_sqlx_err)?,
        applied_by: row.try_get("applied_by").map_err(map_sqlx_err)?,
        applied_at: from_sqlite_ts(&applied_raw, "applied_at")?,
        status: row.try_get("status").map_err(map_sqlx_err)?,
    })
}

pub(crate) fn serialize_roles_json(roles: &[String]) -> CoreResult<String> {
    serde_json::to_string(roles)
        .map_err(|err| CoreError::External(format!("failed to serialize roles_json: {err}")))
}

pub(crate) fn deserialize_roles_json(raw: &str) -> CoreResult<Vec<String>> {
    serde_json::from_str(raw)
        .map_err(|err| CoreError::Database(format!("invalid api_keys.roles_json: {err}")))
}

pub(crate) fn serialize_auth_policy_json(policy: &AuthPolicyState) -> CoreResult<String> {
    serde_json::to_string(policy)
        .map_err(|err| CoreError::External(format!("failed to serialize auth_policy_state: {err}")))
}

pub(crate) fn deserialize_auth_policy_json(
    policy_json: &str,
    encrypted_secrets_json: Option<String>,
    version: i64,
    updated_at: DateTime<Utc>,
) -> CoreResult<AuthPolicyState> {
    let mut parsed: AuthPolicyState = serde_json::from_str(policy_json).map_err(|err| {
        CoreError::Database(format!("invalid auth_policy_state.policy_json: {err}"))
    })?;
    parsed.encrypted_secrets_json = encrypted_secrets_json;
    parsed.version = version;
    parsed.updated_at = updated_at;
    Ok(parsed)
}

fn row_to_api_key(row: &SqliteRow) -> CoreResult<ApiKeyRecord> {
    let roles_raw: String = row.try_get("roles_json").map_err(map_sqlx_err)?;
    let created_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let expires_raw: Option<String> = row.try_get("expires_at").map_err(map_sqlx_err)?;
    let revoked_raw: Option<String> = row.try_get("revoked_at").map_err(map_sqlx_err)?;
    let last_used_raw: Option<String> = row.try_get("last_used_at").map_err(map_sqlx_err)?;

    Ok(ApiKeyRecord {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        name: row.try_get("name").map_err(map_sqlx_err)?,
        key_prefix: row.try_get("key_prefix").map_err(map_sqlx_err)?,
        key_hash_hex: row.try_get("key_hash").map_err(map_sqlx_err)?,
        roles: deserialize_roles_json(&roles_raw)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        created_by: row.try_get("created_by").map_err(map_sqlx_err)?,
        created_at: from_sqlite_ts(&created_raw, "created_at")?,
        expires_at: expires_raw
            .as_deref()
            .map(|raw| from_sqlite_ts(raw, "expires_at"))
            .transpose()?,
        revoked_at: revoked_raw
            .as_deref()
            .map(|raw| from_sqlite_ts(raw, "revoked_at"))
            .transpose()?,
        last_used_at: last_used_raw
            .as_deref()
            .map(|raw| from_sqlite_ts(raw, "last_used_at"))
            .transpose()?,
    })
}

fn row_to_auth_policy_state(row: &SqliteRow) -> CoreResult<AuthPolicyState> {
    let policy_json: String = row.try_get("policy_json").map_err(map_sqlx_err)?;
    let encrypted_secrets_json: Option<String> = row
        .try_get("encrypted_secrets_json")
        .map_err(map_sqlx_err)?;
    let version: i64 = row.try_get("version").map_err(map_sqlx_err)?;
    let updated_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;
    deserialize_auth_policy_json(
        &policy_json,
        encrypted_secrets_json,
        version,
        from_sqlite_ts(&updated_raw, "updated_at")?,
    )
}

async fn clear_sqlite_default_for_tenant(
    conn: &mut SqliteConnection,
    tenant_id: Option<&str>,
) -> CoreResult<()> {
    match tenant_id {
        Some(tid) => {
            sqlx::query(
                "UPDATE storage_profiles
                 SET is_default_upload = 0, version = version + 1
                 WHERE tenant_id = ?1 AND is_default_upload = 1",
            )
            .bind(tid)
            .execute(conn)
            .await
            .map_err(map_sqlx_err)?;
        }
        None => {
            sqlx::query(
                "UPDATE storage_profiles
                 SET is_default_upload = 0, version = version + 1
                 WHERE tenant_id IS NULL AND is_default_upload = 1",
            )
            .execute(conn)
            .await
            .map_err(map_sqlx_err)?;
        }
    }
    Ok(())
}

fn row_to_storage_profile(row: &SqliteRow) -> CoreResult<StorageProfileRecord> {
    let last_verified_raw: Option<String> =
        row.try_get("last_verified_at").map_err(map_sqlx_err)?;
    let created_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;
    let is_default: i64 = row.try_get("is_default_upload").map_err(map_sqlx_err)?;
    let enabled: i64 = row.try_get("enabled").map_err(map_sqlx_err)?;

    Ok(StorageProfileRecord {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        provider: row.try_get("provider").map_err(map_sqlx_err)?,
        config_json: row.try_get("config_json").map_err(map_sqlx_err)?,
        encrypted_secrets_json: row
            .try_get("encrypted_secrets_json")
            .map_err(map_sqlx_err)?,
        is_default_upload: is_default != 0,
        enabled: enabled != 0,
        version: row.try_get("version").map_err(map_sqlx_err)?,
        last_verified_at: last_verified_raw
            .as_deref()
            .map(|s| from_sqlite_ts(s, "last_verified_at"))
            .transpose()?,
        created_at: from_sqlite_ts(&created_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_raw, "updated_at")?,
    })
}

pub(crate) fn validate_create_video_inputs(
    asset: &VideoAsset,
    upload: &UploadSession,
) -> CoreResult<()> {
    if upload.video_id != asset.id {
        return Err(CoreError::Validation(format!(
            "upload session video_id '{}' does not match asset id '{}'",
            upload.video_id, asset.id
        )));
    }
    if asset.progress_pct > 100 {
        return Err(CoreError::Validation(format!(
            "progress_pct {} exceeds 100",
            asset.progress_pct
        )));
    }
    Ok(())
}

async fn insert_video_and_upload_tx(
    conn: &mut SqliteConnection,
    asset: &VideoAsset,
    upload: &UploadSession,
) -> CoreResult<()> {
    let total_bytes = u64_to_i64(upload.total_bytes, "total_bytes")?;
    let received_bytes = u64_to_i64(upload.received_bytes, "received_bytes")?;
    let completed_at = upload.completed.then(|| to_sqlite_ts(upload.updated_at));

    sqlx::query(
        "INSERT INTO videos (
            id, tenant_id, title, original_filename, source_type, manifest_mode,
            status, progress_pct, stage_detail, source_key, hls_master_key, dash_manifest_key,
            poster_key, storyboard_key, has_dash, duration_secs, source_width,
            source_height, webhook_url, error_message, storage_location, encryption_mode, created_at, updated_at
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6,
            ?7, ?8, ?9, ?10, ?11, ?12,
            ?13, ?14, ?15, ?16, ?17,
            ?18, ?19, ?20, ?21, ?22, ?23, ?24
        )",
    )
    .bind(&asset.id)
    .bind(&asset.tenant_id)
    .bind(&asset.title)
    .bind(&asset.original_filename)
    .bind(asset.source_type.as_str())
    .bind(asset.manifest_mode.as_str())
    .bind(asset.status.as_str())
    .bind(i64::from(asset.progress_pct))
    .bind(&asset.stage_detail)
    .bind(&asset.source_key)
    .bind(&asset.hls_master_key)
    .bind(&asset.dash_manifest_key)
    .bind(&asset.poster_key)
    .bind(&asset.storyboard_key)
    .bind(bool_to_i64(asset.has_dash))
    .bind(asset.duration_secs)
    .bind(asset.source_width.map(i64::from))
    .bind(asset.source_height.map(i64::from))
    .bind(&asset.webhook_url)
    .bind(&asset.error_message)
    .bind(if asset.storage_location.trim().is_empty() {
        "local"
    } else {
        asset.storage_location.trim()
    })
    .bind(asset.encryption_mode.as_deref())
    .bind(to_sqlite_ts(asset.created_at))
    .bind(to_sqlite_ts(asset.updated_at))
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;

    sqlx::query(
        "INSERT INTO upload_sessions (
            id, video_id, target_key, storage_upload_id, total_bytes,
            received_bytes, completed, completed_at, created_at, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
    )
    .bind(&upload.id)
    .bind(&upload.video_id)
    .bind(&upload.target_key)
    .bind(&upload.storage_upload_id)
    .bind(total_bytes)
    .bind(received_bytes)
    .bind(bool_to_i64(upload.completed))
    .bind(completed_at)
    .bind(to_sqlite_ts(upload.created_at))
    .bind(to_sqlite_ts(upload.updated_at))
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;

    Ok(())
}

async fn upsert_idempotency_record_tx(
    conn: &mut SqliteConnection,
    record: &IdempotencyRecord,
    now_ts: &str,
) -> CoreResult<()> {
    sqlx::query(
        "INSERT INTO idempotency_keys (
            tenant_scope, idempotency_key, request_hash, response_status, response_body, created_at, expires_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
        ON CONFLICT(tenant_scope, idempotency_key) DO UPDATE SET
            request_hash = excluded.request_hash,
            response_status = excluded.response_status,
            response_body = excluded.response_body,
            created_at = excluded.created_at,
            expires_at = excluded.expires_at
        WHERE idempotency_keys.expires_at <= ?8",
    )
    .bind(&record.tenant_scope)
    .bind(&record.idempotency_key)
    .bind(&record.request_hash)
    .bind(i64::from(record.response_status))
    .bind(&record.response_body)
    .bind(to_sqlite_ts(record.created_at))
    .bind(to_sqlite_ts(record.expires_at))
    .bind(now_ts)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;

    Ok(())
}

async fn insert_webhook_outbox_tx(
    conn: &mut SqliteConnection,
    entry: &WebhookOutboxEntry,
) -> CoreResult<()> {
    sqlx::query(
        "INSERT INTO webhook_outbox (
            id, video_id, event_type, target_url, payload_json, status,
            attempts, max_attempts, next_attempt_at, lease_token, last_error, created_at, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
    )
    .bind(&entry.id)
    .bind(&entry.video_id)
    .bind(&entry.event_type)
    .bind(&entry.target_url)
    .bind(&entry.payload_json)
    .bind(entry.status.as_str())
    .bind(i64::from(entry.attempts))
    .bind(i64::from(entry.max_attempts))
    .bind(to_sqlite_ts(entry.next_attempt_at))
    .bind(&entry.lease_token)
    .bind(&entry.last_error)
    .bind(to_sqlite_ts(entry.created_at))
    .bind(to_sqlite_ts(entry.updated_at))
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(())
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

fn is_in_memory_sqlite(database_url: &str, options: &SqliteConnectOptions) -> bool {
    database_url == ":memory:"
        || database_url.starts_with("sqlite::memory:")
        || database_url.starts_with("sqlite://:memory:")
        || database_url.contains("mode=memory")
        || options.get_filename() == Path::new(":memory:")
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

fn to_sqlite_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn from_sqlite_ts(raw: &str, field: &str) -> CoreResult<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| CoreError::Database(format!("invalid timestamp in '{field}': {err}")))
}

fn bool_to_i64(value: bool) -> i64 {
    i64::from(value)
}

pub(crate) fn u64_to_i64(value: u64, field: &str) -> CoreResult<i64> {
    i64::try_from(value)
        .map_err(|_| CoreError::Validation(format!("{field} value {value} exceeds i64::MAX")))
}

fn i64_to_u8(value: i64, field: &str) -> CoreResult<u8> {
    u8::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u8 in '{field}': {value}")))
}

fn i64_to_u32(value: i64, field: &str) -> CoreResult<u32> {
    u32::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u32 in '{field}': {value}")))
}

pub(crate) fn i64_to_u64(value: i64, field: &str) -> CoreResult<u64> {
    u64::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u64 in '{field}': {value}")))
}

fn row_to_video_asset(row: &SqliteRow) -> CoreResult<VideoAsset> {
    let source_type_raw: String = row.try_get("source_type").map_err(map_sqlx_err)?;
    let manifest_mode_raw: String = row.try_get("manifest_mode").map_err(map_sqlx_err)?;
    let status_raw: String = row.try_get("status").map_err(map_sqlx_err)?;
    let progress_pct_raw: i64 = row.try_get("progress_pct").map_err(map_sqlx_err)?;
    let has_dash_raw: i64 = row.try_get("has_dash").map_err(map_sqlx_err)?;
    let source_width_raw: Option<i64> = row.try_get("source_width").map_err(map_sqlx_err)?;
    let source_height_raw: Option<i64> = row.try_get("source_height").map_err(map_sqlx_err)?;
    let created_at_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_at_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;

    Ok(VideoAsset {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        title: row.try_get("title").map_err(map_sqlx_err)?,
        original_filename: row.try_get("original_filename").map_err(map_sqlx_err)?,
        source_type: SourceType::from_str(&source_type_raw)?,
        manifest_mode: ManifestMode::from_str(&manifest_mode_raw)?,
        status: VideoStatus::from_str(&status_raw)?,
        progress_pct: i64_to_u8(progress_pct_raw, "progress_pct")?,
        stage_detail: row.try_get("stage_detail").map_err(map_sqlx_err)?,
        source_key: row.try_get("source_key").map_err(map_sqlx_err)?,
        hls_master_key: row.try_get("hls_master_key").map_err(map_sqlx_err)?,
        dash_manifest_key: row.try_get("dash_manifest_key").map_err(map_sqlx_err)?,
        poster_key: row.try_get("poster_key").map_err(map_sqlx_err)?,
        storyboard_key: row.try_get("storyboard_key").map_err(map_sqlx_err)?,
        has_dash: has_dash_raw != 0,
        duration_secs: row.try_get("duration_secs").map_err(map_sqlx_err)?,
        source_width: source_width_raw
            .map(|v| i64_to_u32(v, "source_width"))
            .transpose()?,
        source_height: source_height_raw
            .map(|v| i64_to_u32(v, "source_height"))
            .transpose()?,
        webhook_url: row.try_get("webhook_url").map_err(map_sqlx_err)?,
        error_message: row.try_get("error_message").map_err(map_sqlx_err)?,
        storage_location: row
            .try_get::<Option<String>, _>("storage_location")
            .map_err(map_sqlx_err)?
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "local".to_string()),
        encryption_mode: row.try_get("encryption_mode").unwrap_or(None),
        created_at: from_sqlite_ts(&created_at_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_at_raw, "updated_at")?,
    })
}

fn row_to_rendition(row: &SqliteRow) -> CoreResult<Rendition> {
    let codec_raw: String = row.try_get("codec").map_err(map_sqlx_err)?;
    let audio_codec_raw: Option<String> = row.try_get("audio_codec").map_err(map_sqlx_err)?;
    let width_raw: i64 = row.try_get("width").map_err(map_sqlx_err)?;
    let height_raw: i64 = row.try_get("height").map_err(map_sqlx_err)?;
    let bitrate_raw: i64 = row.try_get("bitrate_kbps").map_err(map_sqlx_err)?;
    let audio_kbps_raw: Option<i64> = row.try_get("audio_kbps").map_err(map_sqlx_err)?;
    let size_bytes_raw: Option<i64> = row.try_get("size_bytes").map_err(map_sqlx_err)?;
    let created_at_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;

    Ok(Rendition {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        profile_name: row.try_get("profile_name").map_err(map_sqlx_err)?,
        codec: Codec::from_str(&codec_raw)?,
        audio_codec: audio_codec_raw
            .as_deref()
            .map(AudioCodec::from_str)
            .transpose()?,
        width: i64_to_u32(width_raw, "width")?,
        height: i64_to_u32(height_raw, "height")?,
        bitrate_kbps: i64_to_u32(bitrate_raw, "bitrate_kbps")?,
        audio_kbps: audio_kbps_raw
            .map(|v| i64_to_u32(v, "audio_kbps"))
            .transpose()?,
        playlist_key: row.try_get("playlist_key").map_err(map_sqlx_err)?,
        size_bytes: size_bytes_raw
            .map(|v| i64_to_u64(v, "size_bytes"))
            .transpose()?,
        created_at: from_sqlite_ts(&created_at_raw, "created_at")?,
    })
}

fn row_to_upload_session(row: &SqliteRow) -> CoreResult<UploadSession> {
    let total_bytes_raw: i64 = row.try_get("total_bytes").map_err(map_sqlx_err)?;
    let received_bytes_raw: i64 = row.try_get("received_bytes").map_err(map_sqlx_err)?;
    let completed_raw: i64 = row.try_get("completed").map_err(map_sqlx_err)?;
    let created_at_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_at_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;

    Ok(UploadSession {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        target_key: row.try_get("target_key").map_err(map_sqlx_err)?,
        storage_upload_id: row.try_get("storage_upload_id").map_err(map_sqlx_err)?,
        total_bytes: i64_to_u64(total_bytes_raw, "total_bytes")?,
        received_bytes: i64_to_u64(received_bytes_raw, "received_bytes")?,
        completed: completed_raw != 0,
        created_at: from_sqlite_ts(&created_at_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_at_raw, "updated_at")?,
    })
}

fn row_to_upload_part(row: &SqliteRow) -> CoreResult<UploadPartRecord> {
    let part_number_raw: i64 = row.try_get("part_number").map_err(map_sqlx_err)?;
    let offset_start_raw: i64 = row.try_get("offset_start").map_err(map_sqlx_err)?;
    let size_bytes_raw: i64 = row.try_get("size_bytes").map_err(map_sqlx_err)?;

    Ok(UploadPartRecord {
        upload_id: row.try_get("upload_id").map_err(map_sqlx_err)?,
        part_number: i64_to_u32(part_number_raw, "part_number")?,
        storage_key: row.try_get("storage_key").map_err(map_sqlx_err)?,
        offset_start: i64_to_u64(offset_start_raw, "offset_start")?,
        size_bytes: i64_to_u64(size_bytes_raw, "size_bytes")?,
    })
}

fn row_to_idempotency_record(row: &SqliteRow) -> CoreResult<IdempotencyRecord> {
    let status_raw: i64 = row.try_get("response_status").map_err(map_sqlx_err)?;
    let status = u16::try_from(status_raw)
        .map_err(|_| CoreError::Database(format!("out-of-range response_status: {status_raw}")))?;
    let created_at_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let expires_at_raw: String = row.try_get("expires_at").map_err(map_sqlx_err)?;

    Ok(IdempotencyRecord {
        tenant_scope: row.try_get("tenant_scope").map_err(map_sqlx_err)?,
        idempotency_key: row.try_get("idempotency_key").map_err(map_sqlx_err)?,
        request_hash: row.try_get("request_hash").map_err(map_sqlx_err)?,
        response_status: status,
        response_body: row.try_get("response_body").map_err(map_sqlx_err)?,
        created_at: from_sqlite_ts(&created_at_raw, "created_at")?,
        expires_at: from_sqlite_ts(&expires_at_raw, "expires_at")?,
    })
}

fn row_to_webhook_outbox(row: &SqliteRow) -> CoreResult<WebhookOutboxEntry> {
    let status_raw: String = row.try_get("status").map_err(map_sqlx_err)?;
    let attempts_raw: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let max_attempts_raw: i64 = row.try_get("max_attempts").map_err(map_sqlx_err)?;
    let next_attempt_raw: String = row.try_get("next_attempt_at").map_err(map_sqlx_err)?;
    let created_at_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_at_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;

    Ok(WebhookOutboxEntry {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        event_type: row.try_get("event_type").map_err(map_sqlx_err)?,
        target_url: row.try_get("target_url").map_err(map_sqlx_err)?,
        payload_json: row.try_get("payload_json").map_err(map_sqlx_err)?,
        status: WebhookOutboxStatus::from_str(&status_raw)?,
        attempts: i64_to_u32(attempts_raw, "attempts")?,
        max_attempts: i64_to_u32(max_attempts_raw, "max_attempts")?,
        next_attempt_at: from_sqlite_ts(&next_attempt_raw, "next_attempt_at")?,
        lease_token: row.try_get("lease_token").map_err(map_sqlx_err)?,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        created_at: from_sqlite_ts(&created_at_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_at_raw, "updated_at")?,
    })
}

fn row_to_upload_resumption_meta(row: &SqliteRow) -> CoreResult<UploadResumptionMeta> {
    let last_activity_raw: String = row.try_get("last_activity_at").map_err(map_sqlx_err)?;
    let expires_raw: String = row.try_get("expires_at").map_err(map_sqlx_err)?;

    Ok(UploadResumptionMeta {
        upload_id: row.try_get("id").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        upload_fingerprint: row.try_get("upload_fingerprint").map_err(map_sqlx_err)?,
        upload_strategy: row.try_get("upload_strategy").map_err(map_sqlx_err)?,
        multipart_upload_id: row.try_get("multipart_upload_id").map_err(map_sqlx_err)?,
        last_activity_at: from_sqlite_ts(&last_activity_raw, "last_activity_at")?,
        expires_at: from_sqlite_ts(&expires_raw, "expires_at")?,
    })
}

fn row_to_deletion_job(row: &SqliteRow) -> CoreResult<DeletionJobRecord> {
    let status_raw: String = row.try_get("status").map_err(map_sqlx_err)?;
    let attempts_raw: i64 = row.try_get("attempts").map_err(map_sqlx_err)?;
    let next_retry_raw: String = row.try_get("next_retry_at").map_err(map_sqlx_err)?;
    let reclaimed_raw: i64 = row.try_get("reclaimed_bytes").map_err(map_sqlx_err)?;
    let created_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;

    Ok(DeletionJobRecord {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        video_id: row.try_get("video_id").map_err(map_sqlx_err)?,
        tenant_id: row.try_get("tenant_id").map_err(map_sqlx_err)?,
        storage_location: row.try_get("storage_location").map_err(map_sqlx_err)?,
        upload_id: row.try_get("upload_id").map_err(map_sqlx_err)?,
        multipart_upload_id: row.try_get("multipart_upload_id").map_err(map_sqlx_err)?,
        status: DeletionJobStatus::from_str(&status_raw)?,
        attempts: i64_to_u32(attempts_raw, "attempts")?,
        next_retry_at: from_sqlite_ts(&next_retry_raw, "next_retry_at")?,
        last_error: row.try_get("last_error").map_err(map_sqlx_err)?,
        reclaimed_bytes: i64_to_u64(reclaimed_raw, "reclaimed_bytes")?,
        created_at: from_sqlite_ts(&created_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_raw, "updated_at")?,
    })
}

pub(crate) fn is_lease_expired_at(
    normalized_status: &str,
    lease_expires_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> bool {
    normalized_status == "running" && lease_expires_at.is_some_and(|exp| exp <= now)
}

pub(crate) fn normalize_log_level(level: &str) -> String {
    match level.trim().to_ascii_uppercase().as_str() {
        "TRACE" | "DEBUG" | "INFO" | "WARN" | "ERROR" => level.trim().to_ascii_uppercase(),
        "WARNING" => "WARN".to_string(),
        _ => "INFO".to_string(),
    }
}

pub(crate) fn validate_stage_key(stage: &str) -> CoreResult<&str> {
    let trimmed = stage.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(CoreError::Validation(
            "stage key must be 1..=64 characters".to_string(),
        ));
    }
    Ok(trimmed)
}

pub(crate) fn merge_stage_timing_json(
    existing_json: &str,
    stage: &str,
    duration_ms: u64,
) -> CoreResult<String> {
    let mut map: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(existing_json).unwrap_or_default();
    map.insert(
        stage.to_string(),
        serde_json::Value::Number(serde_json::Number::from(duration_ms)),
    );
    serde_json::to_string(&map)
        .map_err(|err| CoreError::External(format!("failed serializing stage timings: {err}")))
}

pub(crate) fn compute_upload_stalled_expired(
    last_activity: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
    completed: bool,
    now: DateTime<Utc>,
) -> (bool, bool) {
    if completed {
        return (false, false);
    }
    let is_expired = match expires_at {
        Some(exp) => exp <= now,
        None => {
            now.signed_duration_since(last_activity).num_seconds()
                >= DEFAULT_ADMIN_UPLOAD_EXPIRY_SECS
        }
    };
    let is_stalled = !is_expired && now.signed_duration_since(last_activity).num_seconds() >= 120;
    (is_stalled, is_expired)
}

pub(crate) fn normalize_admin_upload_status_filter(filter: Option<&str>) -> Option<String> {
    match filter
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("active") => Some("active".to_string()),
        Some("stalled") => Some("stalled".to_string()),
        Some("expired") => Some("expired".to_string()),
        Some("completed") => Some("completed".to_string()),
        _ => None,
    }
}

async fn insert_webhook_outbox_sqlite(
    conn: &mut SqliteConnection,
    entry: &WebhookOutboxEntry,
) -> CoreResult<()> {
    let next_attempt_ts = to_sqlite_ts(entry.next_attempt_at);
    let created_ts = to_sqlite_ts(entry.created_at);
    let updated_ts = to_sqlite_ts(entry.updated_at);
    sqlx::query(
        "INSERT INTO webhook_outbox (
            id, video_id, event_type, target_url, payload_json, status,
            attempts, max_attempts, next_attempt_at, lease_token, last_error,
            created_at, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
    )
    .bind(&entry.id)
    .bind(&entry.video_id)
    .bind(&entry.event_type)
    .bind(&entry.target_url)
    .bind(&entry.payload_json)
    .bind(entry.status.as_str())
    .bind(i64::from(entry.attempts))
    .bind(i64::from(entry.max_attempts))
    .bind(&next_attempt_ts)
    .bind(&entry.lease_token)
    .bind(&entry.last_error)
    .bind(&created_ts)
    .bind(&updated_ts)
    .execute(conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(())
}

fn row_to_admin_worker_record(
    row: &SqliteRow,
    now: DateTime<Utc>,
    stale_after_secs: i64,
) -> CoreResult<AdminWorkerRecord> {
    let last_hb_raw: String = row.try_get("last_heartbeat_at").map_err(map_sqlx_err)?;
    let started_raw: String = row.try_get("started_at").map_err(map_sqlx_err)?;
    let last_heartbeat_at = from_sqlite_ts(&last_hb_raw, "last_heartbeat_at")?;
    let started_at = from_sqlite_ts(&started_raw, "started_at")?;
    let is_stale = now.signed_duration_since(last_heartbeat_at).num_seconds() > stale_after_secs;
    Ok(AdminWorkerRecord {
        worker_id: row.try_get("worker_id").map_err(map_sqlx_err)?,
        hostname: row.try_get("hostname").map_err(map_sqlx_err)?,
        server_mode: row.try_get("server_mode").map_err(map_sqlx_err)?,
        executor_kind: row.try_get("executor_kind").map_err(map_sqlx_err)?,
        accel: row.try_get("accel").map_err(map_sqlx_err)?,
        active_jobs: i64_to_u32(
            row.try_get("active_jobs").map_err(map_sqlx_err)?,
            "active_jobs",
        )?,
        max_concurrent_jobs: i64_to_u32(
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

fn row_to_execution_log(row: &SqliteRow) -> CoreResult<ExecutionLogEntry> {
    let occurred_raw: String = row.try_get("occurred_at").map_err(map_sqlx_err)?;
    Ok(ExecutionLogEntry {
        id: row.try_get("id").map_err(map_sqlx_err)?,
        occurred_at: from_sqlite_ts(&occurred_raw, "occurred_at")?,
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

fn row_to_admin_upload_record(
    row: &SqliteRow,
    now: DateTime<Utc>,
) -> CoreResult<AdminUploadRecord> {
    let received_bytes = i64_to_u64(
        row.try_get("received_bytes").map_err(map_sqlx_err)?,
        "received_bytes",
    )?;
    let total_bytes = i64_to_u64(
        row.try_get("total_bytes").map_err(map_sqlx_err)?,
        "total_bytes",
    )?;
    let parts_completed = i64_to_u32(
        row.try_get("parts_completed").map_err(map_sqlx_err)?,
        "parts_completed",
    )?;
    let completed: i64 = row.try_get("completed").map_err(map_sqlx_err)?;
    let video_pct = i64_to_u8(
        row.try_get("progress_pct").map_err(map_sqlx_err)?,
        "progress_pct",
    )?;
    let created_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;
    let created_at = from_sqlite_ts(&created_raw, "created_at")?;
    let updated_at = from_sqlite_ts(&updated_raw, "updated_at")?;
    let last_activity_raw: Option<String> =
        row.try_get("last_activity_at").map_err(map_sqlx_err)?;
    let last_activity_at = last_activity_raw
        .as_deref()
        .map(|s| from_sqlite_ts(s, "last_activity_at"))
        .transpose()?;
    let expires_raw: Option<String> = row.try_get("expires_at").map_err(map_sqlx_err)?;
    let expires_at = expires_raw
        .as_deref()
        .map(|s| from_sqlite_ts(s, "expires_at"))
        .transpose()?;
    let completed_bool = completed != 0;
    let progress_pct = if completed_bool {
        100
    } else if total_bytes > 0 && received_bytes > 0 {
        ((received_bytes.saturating_mul(100)) / total_bytes).min(99) as u8
    } else {
        video_pct.min(99)
    };
    let (is_stalled, is_expired) = compute_upload_stalled_expired(
        last_activity_at.unwrap_or(updated_at),
        expires_at,
        completed_bool,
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
        completed: completed_bool,
        is_stalled,
        is_expired,
        last_activity_at,
        expires_at,
        created_at,
        updated_at,
    })
}

fn row_to_admin_video_record(row: &SqliteRow) -> CoreResult<AdminVideoRecord> {
    let created_raw: String = row.try_get("created_at").map_err(map_sqlx_err)?;
    let updated_raw: String = row.try_get("updated_at").map_err(map_sqlx_err)?;
    let dash_key: Option<String> = row.try_get("dash_manifest_key").map_err(map_sqlx_err)?;
    let w_raw: Option<i64> = row.try_get("source_width").map_err(map_sqlx_err)?;
    let h_raw: Option<i64> = row.try_get("source_height").map_err(map_sqlx_err)?;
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
        progress_pct: i64_to_u8(
            row.try_get("progress_pct").map_err(map_sqlx_err)?,
            "progress_pct",
        )?,
        stage_detail: row.try_get("stage_detail").map_err(map_sqlx_err)?,
        storage_location: row.try_get("storage_location").map_err(map_sqlx_err)?,
        encryption_mode: row.try_get("encryption_mode").map_err(map_sqlx_err)?,
        duration_secs: row.try_get("duration_secs").map_err(map_sqlx_err)?,
        source_width: w_raw.map(|v| i64_to_u32(v, "source_width")).transpose()?,
        source_height: h_raw.map(|v| i64_to_u32(v, "source_height")).transpose()?,
        has_dash: dash_key.as_deref().is_some_and(|s| !s.trim().is_empty()),
        error_message: row.try_get("error_message").map_err(map_sqlx_err)?,
        stage_timings_json: row.try_get("stage_timings_json").map_err(map_sqlx_err)?,
        created_at: from_sqlite_ts(&created_raw, "created_at")?,
        updated_at: from_sqlite_ts(&updated_raw, "updated_at")?,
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

        // Connection returned to single-conn pool MUST NOT have a dangling open transaction.
        let tx2 = ImmediateTx::begin(&pool).await.expect(
            "pooled connection must be rolled back on COMMIT failure so subsequent BEGIN IMMEDIATE succeeds",
        );
        tx2.rollback().await;
    }
}
