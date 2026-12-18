//! Persistent metadata store port and interface-segregated domain repository sub-traits.

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use super::auth_ops::MaintenanceLockGuard;
use crate::{
    AdminJobRecord, AdminOverviewSnapshot, AdminUploadRecord, AdminVideoRecord, AdminWorkerRecord,
    ApiKeyRecord, AuditEvent, AuthPolicyState, CoreError, CoreResult, DeletionJobRecord,
    DeploymentManifestRecord, ExecutionLogEntry, ExecutionLogFilter, IdempotencyRecord, Rendition,
    RuntimePolicySnapshot, StorageProfileRecord, TenantQuotaPolicy, TenantUsageSummary,
    UploadPartRecord, UploadResumptionMeta, UploadSession, VideoAsset, VideoCursor, VideoStatus,
    WebhookOutboxEntry,
};

/// Input parameters for [`MetadataStore::finalize_leased_video_artifacts`].
pub struct FinalizeVideoCompletion<'a> {
    pub job_id: &'a str,
    pub worker_id: &'a str,
    pub attempt: i32,
    pub expected_dispatch_generation: Option<u32>,
    pub video_id: &'a str,
    pub duration_secs: f64,
    pub source_width: u32,
    pub source_height: u32,
    pub has_dash: bool,
    pub encryption_mode: &'a str,
    pub storyboard_vtt_key: Option<&'a str>,
    pub renditions: &'a [Rendition],
    pub stage_timings_ms: &'a std::collections::HashMap<String, u64>,
    pub outbox_entry: Option<&'a WebhookOutboxEntry>,
}

/// Narrow ISP repository for video asset CRUD, state transitions, and rendition persistence.
#[async_trait]
pub trait VideoRepository: Send + Sync {
    async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()>;
    async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset>;
    async fn list_videos(&self, limit: u32, offset: u32) -> CoreResult<Vec<VideoAsset>>;
    async fn list_videos_scoped(
        &self,
        tenant_id: Option<&str>,
        cursor: Option<&VideoCursor>,
        limit: u32,
        offset: u32,
    ) -> CoreResult<Vec<VideoAsset>>;
    async fn transition_video_status(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
    ) -> CoreResult<()>;
    async fn set_video_stage_progress(
        &self,
        video_id: &str,
        progress_pct: u8,
        stage_detail: Option<&str>,
    ) -> CoreResult<()>;
    async fn set_video_metadata(
        &self,
        video_id: &str,
        duration_secs: f64,
        width: u32,
        height: u32,
        has_dash: bool,
    ) -> CoreResult<()>;
    async fn set_storyboard_key(
        &self,
        video_id: &str,
        storyboard_key: Option<&str>,
    ) -> CoreResult<()>;
    async fn set_video_encryption_mode(
        &self,
        video_id: &str,
        encryption_mode: &str,
    ) -> CoreResult<()>;
    async fn save_renditions(&self, video_id: &str, renditions: &[Rendition]) -> CoreResult<()>;
    async fn get_renditions(&self, video_id: &str) -> CoreResult<Vec<Rendition>>;
    async fn finalize_leased_video_artifacts(
        &self,
        input: &FinalizeVideoCompletion<'_>,
    ) -> CoreResult<()>;
}

/// Narrow ISP store for upload sessions, writer leases, multipart part state, and resumption.
#[async_trait]
pub trait UploadSessionStore: Send + Sync {
    async fn get_upload_session(&self, upload_id: &str) -> CoreResult<UploadSession>;
    async fn get_upload_by_video(&self, video_id: &str) -> CoreResult<Option<UploadSession>>;
    async fn update_upload_offset(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<DateTime<Utc>>,
    ) -> CoreResult<()>;
    async fn acquire_upload_writer(
        &self,
        upload_id: &str,
        expected_offset: u64,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()>;
    async fn renew_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()>;
    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()>;
    async fn record_upload_chunk_with_quota_check(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()>;
    async fn commit_upload_chunk_and_release(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        completed_at: Option<DateTime<Utc>>,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()>;
    async fn release_upload_writer(&self, upload_id: &str, writer_token: &str) -> CoreResult<()>;
    async fn mark_upload_expired(&self, upload_id: &str, writer_token: &str) -> CoreResult<()>;
    async fn list_upload_parts(&self, upload_id: &str) -> CoreResult<Vec<UploadPartRecord>>;
    async fn find_expired_uploads(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<UploadSession>>;
    async fn save_upload_resumption_meta(&self, meta: &UploadResumptionMeta) -> CoreResult<()>;
    async fn get_upload_resumption_meta(
        &self,
        upload_id: &str,
    ) -> CoreResult<Option<UploadResumptionMeta>>;
    async fn find_resumable_upload(
        &self,
        tenant_id: &str,
        upload_fingerprint: &str,
        total_bytes: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<Option<UploadSession>>;
    async fn touch_upload_activity(
        &self,
        upload_id: &str,
        last_activity_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> CoreResult<()>;
    async fn upsert_multipart_part(&self, part: &UploadPartRecord) -> CoreResult<()>;
    async fn upsert_multipart_parts_batch(&self, parts: &[UploadPartRecord]) -> CoreResult<()>;
    async fn list_active_upload_ids(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<String>>;
    async fn update_upload_client_progress(
        &self,
        upload_id: &str,
        received_bytes: u64,
        progress_pct: u8,
        stage_detail: Option<&str>,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> CoreResult<()>;
}

/// Narrow ISP store for `Idempotency-Key` deduplication.
#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    async fn get_idempotency_record(
        &self,
        tenant_scope: &str,
        idempotency_key: &str,
    ) -> CoreResult<Option<IdempotencyRecord>>;
    async fn put_idempotency_record(&self, record: &IdempotencyRecord) -> CoreResult<()>;
    async fn create_video_idempotent(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: &IdempotencyRecord,
    ) -> CoreResult<Option<IdempotencyRecord>>;
    async fn prune_expired_idempotency_keys(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<u64>;
}

/// Narrow ISP store for transactional webhook outbox delivery and replay.
#[async_trait]
pub trait WebhookOutboxStore: Send + Sync {
    async fn enqueue_webhook_outbox(&self, entry: &WebhookOutboxEntry) -> CoreResult<()>;
    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>>;
    async fn mark_webhook_delivered(&self, id: &str, lease_token: &str) -> CoreResult<bool>;
    async fn reschedule_webhook_outbox(
        &self,
        id: &str,
        lease_token: &str,
        attempts: u32,
        next_attempt_at: DateTime<Utc>,
        last_error: &str,
        dead_letter: bool,
    ) -> CoreResult<bool>;
    async fn list_admin_outbox(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>>;
    async fn replay_admin_outbox(
        &self,
        outbox_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<WebhookOutboxEntry>;
}

/// Narrow ISP store for control-plane security/mutation audit logs.
#[async_trait]
pub trait AuditLogStore: Send + Sync {
    async fn record_audit_event(&self, event: &AuditEvent) -> CoreResult<()>;
    async fn list_audit_events(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AuditEvent>>;
}

/// Narrow ISP store for asynchronous video storage deletion outbox jobs.
#[async_trait]
pub trait DeletionQueueStore: Send + Sync {
    async fn enqueue_video_deletion(&self, job: &DeletionJobRecord) -> CoreResult<()>;
    async fn claim_next_deletion_job(
        &self,
        now: DateTime<Utc>,
    ) -> CoreResult<Option<DeletionJobRecord>>;
    async fn complete_deletion_job_fenced(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        expected_attempts: u32,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()>;
    async fn fail_deletion_job_fenced(
        &self,
        job_id: &str,
        expected_attempts: u32,
        error: &str,
        next_retry_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()>;
    async fn dead_letter_deletion_job_fenced(
        &self,
        job_id: &str,
        expected_attempts: u32,
        error: &str,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()>;
    async fn list_admin_deletions(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<DeletionJobRecord>>;
    async fn retry_admin_deletion(
        &self,
        deletion_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<DeletionJobRecord>;
}

/// Narrow ISP store for cluster storage profiles, runtime policy, deployment manifests, and dynamic auth keys.
#[async_trait]
pub trait ControlPlaneConfigStore: Send + Sync {
    async fn list_storage_profiles(&self) -> CoreResult<Vec<StorageProfileRecord>>;
    async fn get_storage_profile(&self, id: &str) -> CoreResult<Option<StorageProfileRecord>>;
    async fn upsert_storage_profile(
        &self,
        profile: &StorageProfileRecord,
        expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileRecord>;
    async fn set_default_storage_profile(
        &self,
        id: &str,
        tenant_id: Option<&str>,
    ) -> CoreResult<StorageProfileRecord>;
    async fn delete_storage_profile(&self, id: &str) -> CoreResult<bool>;
    async fn list_deployment_manifests(
        &self,
        limit: u32,
    ) -> CoreResult<Vec<DeploymentManifestRecord>>;
    async fn get_deployment_manifest(
        &self,
        version: i64,
    ) -> CoreResult<Option<DeploymentManifestRecord>>;
    async fn get_active_deployment_manifest(&self) -> CoreResult<Option<DeploymentManifestRecord>>;
    async fn save_deployment_manifest(
        &self,
        checksum_sha256: &str,
        manifest_yaml: &str,
        applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord>;
    async fn rollback_deployment_manifest(
        &self,
        version: i64,
        applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord>;
    async fn get_runtime_policy(&self) -> CoreResult<Option<RuntimePolicySnapshot>>;
    async fn upsert_runtime_policy(
        &self,
        policy: &RuntimePolicySnapshot,
    ) -> CoreResult<RuntimePolicySnapshot>;
    async fn list_api_keys(&self) -> CoreResult<Vec<ApiKeyRecord>>;
    async fn create_api_key(&self, record: &ApiKeyRecord) -> CoreResult<()>;
    async fn revoke_api_key(&self, id: &str, now: DateTime<Utc>) -> CoreResult<bool>;
    async fn touch_api_key_last_used(&self, id: &str, now: DateTime<Utc>) -> CoreResult<()>;
    async fn get_auth_policy_state(&self) -> CoreResult<Option<AuthPolicyState>>;
    async fn upsert_auth_policy_state(
        &self,
        policy: &AuthPolicyState,
    ) -> CoreResult<AuthPolicyState>;
}

/// Narrow ISP store for per-tenant quota policies and authoritative usage tracking.
#[async_trait]
pub trait TenantQuotaStore: Send + Sync {
    async fn get_tenant_quota(&self, tenant_id: &str) -> CoreResult<Option<TenantQuotaPolicy>>;
    async fn resolve_effective_tenant_quota(
        &self,
        tenant_id: Option<&str>,
    ) -> CoreResult<Option<TenantQuotaPolicy>>;
    async fn list_tenant_quotas(&self) -> CoreResult<Vec<TenantQuotaPolicy>>;
    async fn upsert_tenant_quota(
        &self,
        policy: &TenantQuotaPolicy,
    ) -> CoreResult<TenantQuotaPolicy>;
    async fn delete_tenant_quota(&self, tenant_id: &str) -> CoreResult<bool>;
    async fn get_tenant_usage(&self, tenant_id: &str) -> CoreResult<TenantUsageSummary>;
    async fn check_and_reserve_tenant_quota(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: Option<&IdempotencyRecord>,
    ) -> CoreResult<Option<IdempotencyRecord>>;
    async fn reconcile_tenant_usage_counters(&self, now: DateTime<Utc>) -> CoreResult<()>;
}

/// Narrow ISP store for distributed advisory maintenance leader election.
#[async_trait]
pub trait LeaderElectionStore: Send + Sync {
    async fn try_acquire_maintenance_leader(
        &self,
        lock_key: i64,
    ) -> CoreResult<Option<Box<dyn MaintenanceLockGuard>>>;
}

/// Narrow ISP store for worker fleet heartbeats, execution logs, stage timings, and admin ops telemetry.
#[async_trait]
pub trait WorkerTelemetryStore: Send + Sync {
    async fn get_admin_overview(&self, now: DateTime<Utc>) -> CoreResult<AdminOverviewSnapshot>;
    async fn list_admin_jobs(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AdminJobRecord>>;
    async fn get_admin_job(&self, job_id: &str) -> CoreResult<Option<AdminJobRecord>>;
    async fn retry_admin_job(&self, job_id: &str, now: DateTime<Utc>)
        -> CoreResult<AdminJobRecord>;
    async fn cancel_admin_job(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord>;
    async fn upsert_worker_heartbeat(&self, worker: &AdminWorkerRecord) -> CoreResult<()>;
    async fn list_active_workers(
        &self,
        now: DateTime<Utc>,
        stale_after_secs: i64,
        limit: u32,
    ) -> CoreResult<Vec<AdminWorkerRecord>>;
    async fn append_execution_log(&self, entry: &ExecutionLogEntry) -> CoreResult<()>;
    async fn list_execution_logs(
        &self,
        filter: &ExecutionLogFilter,
    ) -> CoreResult<Vec<ExecutionLogEntry>>;
    async fn prune_execution_logs(&self, cutoff: DateTime<Utc>) -> CoreResult<u64>;
    async fn record_video_stage_timing(
        &self,
        video_id: &str,
        stage: &str,
        duration_ms: u64,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()>;
    async fn get_video_stage_timings(&self, video_id: &str) -> CoreResult<String>;
    async fn list_admin_uploads(
        &self,
        status_filter: Option<&str>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> CoreResult<Vec<AdminUploadRecord>>;
    async fn list_admin_videos(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AdminVideoRecord>>;
}

/// Port for persistent video metadata, upload session state, and rendition records.
#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()>;
    async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset>;
    async fn list_videos(&self, limit: u32, offset: u32) -> CoreResult<Vec<VideoAsset>>;
    async fn list_videos_scoped(
        &self,
        tenant_id: Option<&str>,
        cursor: Option<&VideoCursor>,
        limit: u32,
        offset: u32,
    ) -> CoreResult<Vec<VideoAsset>> {
        if tenant_id.is_none() && cursor.is_none() {
            return self.list_videos(limit, offset).await;
        }
        let all = self.list_videos(u32::MAX / 2, 0).await?;
        let filtered = all
            .into_iter()
            .filter(|v| match tenant_id {
                Some(tid) => v.tenant_id.as_deref() == Some(tid),
                None => true,
            })
            .filter(|v| match cursor {
                Some(c) => (v.created_at, v.id.as_str()) < (c.created_at, c.id.as_str()),
                None => true,
            });
        let skip = if cursor.is_some() { 0 } else { offset as usize };
        Ok(filtered.skip(skip).take(limit as usize).collect())
    }
    async fn transition_video_status(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
    ) -> CoreResult<()>;
    async fn transition_video_status_with_outbox(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
        outbox: Option<&WebhookOutboxEntry>,
    ) -> CoreResult<()> {
        self.transition_video_status(video_id, next, progress_pct, error_message)
            .await?;
        if let Some(entry) = outbox {
            self.enqueue_webhook_outbox(entry).await?;
        }
        Ok(())
    }
    /// Updates `progress_pct` and `stage_detail` atomically only while the video remains `Processing`.
    async fn set_video_stage_progress(
        &self,
        video_id: &str,
        progress_pct: u8,
        _stage_detail: Option<&str>,
    ) -> CoreResult<()> {
        self.transition_video_status(video_id, VideoStatus::Processing, Some(progress_pct), None)
            .await
    }
    async fn set_video_metadata(
        &self,
        video_id: &str,
        duration_secs: f64,
        width: u32,
        height: u32,
        has_dash: bool,
    ) -> CoreResult<()>;
    async fn set_storyboard_key(
        &self,
        _video_id: &str,
        _storyboard_key: Option<&str>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "set_storyboard_key is not supported on this metadata store".into(),
        ))
    }
    async fn set_video_encryption_mode(
        &self,
        _video_id: &str,
        _encryption_mode: &str,
    ) -> CoreResult<()> {
        Ok(())
    }
    async fn save_renditions(&self, video_id: &str, renditions: &[Rendition]) -> CoreResult<()>;
    async fn get_renditions(&self, video_id: &str) -> CoreResult<Vec<Rendition>>;
    async fn get_upload_session(&self, upload_id: &str) -> CoreResult<UploadSession>;
    async fn get_upload_by_video(&self, video_id: &str) -> CoreResult<Option<UploadSession>>;
    async fn update_upload_offset(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<DateTime<Utc>>,
    ) -> CoreResult<()>;
    async fn acquire_upload_writer(
        &self,
        upload_id: &str,
        expected_offset: u64,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()>;
    async fn renew_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()>;
    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()>;
    /// Records an upload chunk/write and enforces per-tenant `max_storage_bytes` atomically when
    /// `new_offset` increases the upload's effective reserved byte footprint (e.g. unsized `PUT`).
    async fn record_upload_chunk_with_quota_check(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.record_upload_chunk(upload_id, writer_token, expected_offset, new_offset, part)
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
    ) -> CoreResult<()>;
    async fn release_upload_writer(&self, upload_id: &str, writer_token: &str) -> CoreResult<()>;
    async fn mark_upload_expired(&self, upload_id: &str, writer_token: &str) -> CoreResult<()>;
    async fn list_upload_parts(&self, upload_id: &str) -> CoreResult<Vec<UploadPartRecord>>;
    async fn find_expired_uploads(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<UploadSession>>;
    async fn get_idempotency_record(
        &self,
        _tenant_scope: &str,
        _idempotency_key: &str,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        Err(CoreError::Unsupported(
            "idempotency registry is not supported on this metadata store".into(),
        ))
    }
    async fn put_idempotency_record(&self, _record: &IdempotencyRecord) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "idempotency registry is not supported on this metadata store".into(),
        ))
    }
    async fn create_video_idempotent(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: &IdempotencyRecord,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        if let Some(existing) = self
            .get_idempotency_record(&idempotency.tenant_scope, &idempotency.idempotency_key)
            .await?
        {
            if existing.request_hash != idempotency.request_hash {
                return Err(CoreError::Conflict(
                    "idempotency key already used with different request parameters".to_string(),
                ));
            }
            return Ok(Some(existing));
        }
        self.create_video(asset, upload).await?;
        self.put_idempotency_record(idempotency).await?;
        Ok(None)
    }
    async fn prune_expired_idempotency_keys(
        &self,
        _now: DateTime<Utc>,
        _limit: u32,
    ) -> CoreResult<u64> {
        Err(CoreError::Unsupported(
            "idempotency pruning is not supported on this metadata store".into(),
        ))
    }
    async fn enqueue_webhook_outbox(&self, _entry: &WebhookOutboxEntry) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "webhook_outbox is not supported on this metadata store".into(),
        ))
    }
    async fn claim_due_webhook_outbox(
        &self,
        _now: DateTime<Utc>,
        _limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        Err(CoreError::Unsupported(
            "webhook_outbox is not supported on this metadata store".into(),
        ))
    }
    async fn mark_webhook_delivered(&self, _id: &str, _lease_token: &str) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "webhook_outbox is not supported on this metadata store".into(),
        ))
    }
    async fn reschedule_webhook_outbox(
        &self,
        _id: &str,
        _lease_token: &str,
        _attempts: u32,
        _next_attempt_at: DateTime<Utc>,
        _last_error: &str,
        _dead_letter: bool,
    ) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "webhook_outbox is not supported on this metadata store".into(),
        ))
    }
    /// Verifies database connectivity for readiness probes.
    async fn health_check(&self) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "health_check is not implemented on this metadata store".into(),
        ))
    }

    /// Appends an immutable control-plane security/mutation audit record.
    async fn record_audit_event(&self, _event: &AuditEvent) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "audit_events is not supported on this metadata store".into(),
        ))
    }

    /// Lists newest-first audit events, optionally filtered to `tenant_id`.
    async fn list_audit_events(
        &self,
        _tenant_id: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<AuditEvent>> {
        Err(CoreError::Unsupported(
            "audit_events is not supported on this metadata store".into(),
        ))
    }

    /// Lists persisted multi-tenant/global storage profiles ordered by creation time.
    async fn list_storage_profiles(&self) -> CoreResult<Vec<StorageProfileRecord>> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Loads a persisted storage profile by ID.
    async fn get_storage_profile(&self, _id: &str) -> CoreResult<Option<StorageProfileRecord>> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Creates or atomically updates a storage profile with optional optimistic CAS `expected_version`.
    async fn upsert_storage_profile(
        &self,
        _profile: &StorageProfileRecord,
        _expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileRecord> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Atomically sets `id` as the default upload profile (scoped to `tenant_id` or global `None`).
    async fn set_default_storage_profile(
        &self,
        _id: &str,
        _tenant_id: Option<&str>,
    ) -> CoreResult<StorageProfileRecord> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Deletes a persisted storage profile by ID, returning `true` if a row existed.
    async fn delete_storage_profile(&self, _id: &str) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Lists declarative platform deployment manifest revisions ordered newest-first.
    async fn list_deployment_manifests(
        &self,
        _limit: u32,
    ) -> CoreResult<Vec<DeploymentManifestRecord>> {
        Err(CoreError::Unsupported(
            "deployment_manifests registry is not supported on this metadata store".into(),
        ))
    }

    /// Loads a specific deployment manifest revision by version.
    async fn get_deployment_manifest(
        &self,
        _version: i64,
    ) -> CoreResult<Option<DeploymentManifestRecord>> {
        Err(CoreError::Unsupported(
            "deployment_manifests registry is not supported on this metadata store".into(),
        ))
    }

    /// Loads the currently active deployment manifest revision.
    async fn get_active_deployment_manifest(&self) -> CoreResult<Option<DeploymentManifestRecord>> {
        Err(CoreError::Unsupported(
            "deployment_manifests registry is not supported on this metadata store".into(),
        ))
    }

    /// Persists a new active deployment manifest revision (marking prior active revisions superseded).
    async fn save_deployment_manifest(
        &self,
        _checksum_sha256: &str,
        _manifest_yaml: &str,
        _applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        Err(CoreError::Unsupported(
            "deployment_manifests registry is not supported on this metadata store".into(),
        ))
    }

    /// Marks `version` as the active revision again cleanly by cloning/activating it as a new revision.
    async fn rollback_deployment_manifest(
        &self,
        _version: i64,
        _applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        Err(CoreError::Unsupported(
            "deployment_manifests rollback is not supported on this metadata store".into(),
        ))
    }

    /// Loads the active hot-reloadable [`RuntimePolicySnapshot`] if one has been persisted.
    async fn get_runtime_policy(&self) -> CoreResult<Option<RuntimePolicySnapshot>> {
        Err(CoreError::Unsupported(
            "runtime_policies registry is not supported on this metadata store".into(),
        ))
    }

    /// Atomically persists the active [`RuntimePolicySnapshot`], incrementing its monotonic `version`.
    async fn upsert_runtime_policy(
        &self,
        _policy: &RuntimePolicySnapshot,
    ) -> CoreResult<RuntimePolicySnapshot> {
        Err(CoreError::Unsupported(
            "runtime_policies registry is not supported on this metadata store".into(),
        ))
    }

    /// Counts live non-deleted videos referencing `storage_location`.
    async fn count_active_videos_by_storage(&self, _storage_location: &str) -> CoreResult<u64> {
        Err(CoreError::Unsupported(
            "count_active_videos_by_storage is not supported on this metadata store".into(),
        ))
    }

    /// Aggregates bounded O(1) queue, upload backlog, and video library telemetry for `/v1/admin/overview`.
    async fn get_admin_overview(&self, _now: DateTime<Utc>) -> CoreResult<AdminOverviewSnapshot> {
        Err(CoreError::Unsupported(
            "get_admin_overview is not supported on this metadata store".into(),
        ))
    }

    /// Lists up to `limit` (clamped `1..=200`) transcode jobs newest-first, optionally filtered by status.
    async fn list_admin_jobs(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<AdminJobRecord>> {
        Err(CoreError::Unsupported(
            "list_admin_jobs is not supported on this metadata store".into(),
        ))
    }

    /// Lists up to `limit` transcode jobs belonging directly to `video_id` newest-first.
    async fn list_admin_jobs_for_video(
        &self,
        video_id: &str,
        limit: u32,
    ) -> CoreResult<Vec<AdminJobRecord>> {
        let jobs = self.list_admin_jobs(None, limit.max(200)).await?;
        Ok(jobs
            .into_iter()
            .filter(|j| j.video_id == video_id)
            .collect())
    }

    /// Loads a single transcode job by `job_id` directly without scanning bounded lists.
    async fn get_admin_job(&self, job_id: &str) -> CoreResult<Option<AdminJobRecord>> {
        let jobs = self.list_admin_jobs(None, 200).await?;
        Ok(jobs.into_iter().find(|j| j.job_id == job_id))
    }

    /// Resets a `failed` or `cancelled` job back to `queued` and its parent video to `processing` (`queued_for_retry`).
    async fn retry_admin_job(
        &self,
        _job_id: &str,
        _now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        Err(CoreError::Unsupported(
            "retry_admin_job is not supported on this metadata store".into(),
        ))
    }

    /// Transitions a `queued` or `running` job to `cancelled` atomically.
    async fn cancel_admin_job(
        &self,
        _job_id: &str,
        _now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        Err(CoreError::Unsupported(
            "cancel_admin_job is not supported on this metadata store".into(),
        ))
    }

    /// Lists all persisted dynamic API keys newest-first (never returns plaintext keys).
    async fn list_api_keys(&self) -> CoreResult<Vec<ApiKeyRecord>> {
        Err(CoreError::Unsupported(
            "api_keys registry is not supported on this metadata store".into(),
        ))
    }

    /// Persists a newly generated dynamic API key record.
    async fn create_api_key(&self, _record: &ApiKeyRecord) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "api_keys registry is not supported on this metadata store".into(),
        ))
    }

    /// Marks an API key `revoked_at = now` if not already revoked; returns `true` if updated.
    async fn revoke_api_key(&self, _id: &str, _now: DateTime<Utc>) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "api_keys registry is not supported on this metadata store".into(),
        ))
    }

    /// Updates `last_used_at` timestamp for an authenticated API key.
    async fn touch_api_key_last_used(&self, _id: &str, _now: DateTime<Utc>) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "api_keys registry is not supported on this metadata store".into(),
        ))
    }

    /// Loads persisted access-control policy (`auth_policy_state`), if configured dynamically.
    async fn get_auth_policy_state(&self) -> CoreResult<Option<AuthPolicyState>> {
        Err(CoreError::Unsupported(
            "auth_policy_state is not supported on this metadata store".into(),
        ))
    }

    /// Atomically persists dynamic access-control policy and increments its `version`.
    async fn upsert_auth_policy_state(
        &self,
        _policy: &AuthPolicyState,
    ) -> CoreResult<AuthPolicyState> {
        Err(CoreError::Unsupported(
            "auth_policy_state is not supported on this metadata store".into(),
        ))
    }

    /// Saves fingerprint/multipart/retention metadata for an upload session.
    async fn save_upload_resumption_meta(&self, _meta: &UploadResumptionMeta) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "upload_resumption_meta is not supported on this metadata store".into(),
        ))
    }

    /// Loads fingerprint/multipart/retention metadata attached to `upload_id`.
    async fn get_upload_resumption_meta(
        &self,
        _upload_id: &str,
    ) -> CoreResult<Option<UploadResumptionMeta>> {
        Err(CoreError::Unsupported(
            "upload_resumption_meta is not supported on this metadata store".into(),
        ))
    }

    /// Finds the most recent active/resumable upload matching `(tenant_id, upload_fingerprint, total_bytes)`.
    async fn find_resumable_upload(
        &self,
        _tenant_id: &str,
        _upload_fingerprint: &str,
        _total_bytes: u64,
        _now: DateTime<Utc>,
    ) -> CoreResult<Option<UploadSession>> {
        Err(CoreError::Unsupported(
            "find_resumable_upload is not supported on this metadata store".into(),
        ))
    }

    /// Extends upload chunk retention (`last_activity_at` + `expires_at`) on chunk progress.
    async fn touch_upload_activity(
        &self,
        _upload_id: &str,
        _last_activity_at: DateTime<Utc>,
        _expires_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "touch_upload_activity is not supported on this metadata store".into(),
        ))
    }

    /// Upserts a completed multipart part record (`(upload_id, part_number)` idempotent).
    async fn upsert_multipart_part(&self, _part: &UploadPartRecord) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "upload_parts is not supported on this metadata store".into(),
        ))
    }

    /// Upserts multiple multipart part records in a single batch/transaction.
    async fn upsert_multipart_parts_batch(&self, parts: &[UploadPartRecord]) -> CoreResult<()> {
        for part in parts {
            self.upsert_multipart_part(part).await?;
        }
        Ok(())
    }

    /// Atomically tombstones the video as `deleting`, cancels active transcode jobs, and enqueues deletion outbox work.
    async fn enqueue_video_deletion(&self, job: &DeletionJobRecord) -> CoreResult<()> {
        self.transition_video_status(&job.video_id, VideoStatus::Deleting, None, None)
            .await
    }

    /// Claims the next due deletion outbox job (`status IN ('pending', 'failed') AND next_retry_at <= now`).
    async fn claim_next_deletion_job(
        &self,
        _now: DateTime<Utc>,
    ) -> CoreResult<Option<DeletionJobRecord>> {
        Err(CoreError::Unsupported(
            "deletion_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Marks a deletion job `completed`, records reclaimed bytes, and finalizes the video row to `deleted`.
    async fn complete_deletion_job(
        &self,
        _job_id: &str,
        _video_id: &str,
        _reclaimed_bytes: u64,
        _finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "deletion_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Fenced deletion completion verifying `status = 'processing'` and `attempts = expected_attempts`.
    async fn complete_deletion_job_fenced(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        _expected_attempts: u32,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        self.complete_deletion_job(job_id, video_id, reclaimed_bytes, finished_at)
            .await
    }

    /// Schedules an asynchronous deletion job retry with backoff after a transient storage failure.
    async fn fail_deletion_job(
        &self,
        _job_id: &str,
        _error: &str,
        _next_retry_at: DateTime<Utc>,
        _updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "deletion_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Fenced deletion retry scheduling verifying `status = 'processing'` and `attempts = expected_attempts`.
    async fn fail_deletion_job_fenced(
        &self,
        job_id: &str,
        _expected_attempts: u32,
        error: &str,
        next_retry_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        self.fail_deletion_job(job_id, error, next_retry_at, updated_at)
            .await
    }

    /// Moves a deletion job into permanent `dead_letter` state after exhausting max retries.
    async fn dead_letter_deletion_job(
        &self,
        job_id: &str,
        error: &str,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        self.fail_deletion_job(
            job_id,
            error,
            updated_at + chrono::Duration::days(3650),
            updated_at,
        )
        .await
    }

    /// Fenced deletion dead-letter transition verifying `status = 'processing'` and `attempts = expected_attempts`.
    async fn dead_letter_deletion_job_fenced(
        &self,
        job_id: &str,
        _expected_attempts: u32,
        error: &str,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        self.dead_letter_deletion_job(job_id, error, updated_at)
            .await
    }

    /// Returns active incomplete upload session IDs whose sessions have not expired yet.
    async fn list_active_upload_ids(
        &self,
        _cutoff: DateTime<Utc>,
        _now: DateTime<Utc>,
        _limit: u32,
    ) -> CoreResult<Vec<String>> {
        Err(CoreError::Unsupported(
            "list_active_upload_ids is not supported on this metadata store".into(),
        ))
    }

    /// Upserts a live worker heartbeat snapshot for `/v1/admin/workers` and fleet telemetry.
    async fn upsert_worker_heartbeat(&self, _worker: &AdminWorkerRecord) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "upsert_worker_heartbeat is not supported on this metadata store".into(),
        ))
    }

    /// Lists worker heartbeats ordered newest-first, flagging entries older than `stale_after_secs`.
    async fn list_active_workers(
        &self,
        _now: DateTime<Utc>,
        _stale_after_secs: i64,
        _limit: u32,
    ) -> CoreResult<Vec<AdminWorkerRecord>> {
        Err(CoreError::Unsupported(
            "list_active_workers is not supported on this metadata store".into(),
        ))
    }

    /// Persists a cross-node execution/error log entry into `execution_logs`.
    async fn append_execution_log(&self, _entry: &ExecutionLogEntry) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "execution_logs is not supported on this metadata store".into(),
        ))
    }

    /// Queries persisted `execution_logs` ordered newest-first matching optional filters.
    async fn list_execution_logs(
        &self,
        _filter: &ExecutionLogFilter,
    ) -> CoreResult<Vec<ExecutionLogEntry>> {
        Err(CoreError::Unsupported(
            "execution_logs is not supported on this metadata store".into(),
        ))
    }

    /// Deletes persisted `execution_logs` older than `cutoff`, returning rows deleted.
    async fn prune_execution_logs(&self, _cutoff: DateTime<Utc>) -> CoreResult<u64> {
        Err(CoreError::Unsupported(
            "execution_logs is not supported on this metadata store".into(),
        ))
    }

    /// Merges a stage duration (`stage -> duration_ms`) into `videos.stage_timings_json`.
    async fn record_video_stage_timing(
        &self,
        _video_id: &str,
        _stage: &str,
        _duration_ms: u64,
        _updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "record_video_stage_timing is not supported on this metadata store".into(),
        ))
    }

    /// Returns serialized `videos.stage_timings_json` for a video.
    async fn get_video_stage_timings(&self, _video_id: &str) -> CoreResult<String> {
        Err(CoreError::Unsupported(
            "get_video_stage_timings is not supported on this metadata store".into(),
        ))
    }

    /// Updates client-reported upload progress (`received_bytes`, `progress_pct`) for live tracking.
    async fn update_upload_client_progress(
        &self,
        _upload_id: &str,
        _received_bytes: u64,
        _progress_pct: u8,
        _stage_detail: Option<&str>,
        _now: DateTime<Utc>,
        _expires_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "update_upload_client_progress is not supported on this metadata store".into(),
        ))
    }

    /// Lists upload sessions with progress/stall/expiry indicators for `/v1/admin/uploads`.
    async fn list_admin_uploads(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
        _now: DateTime<Utc>,
    ) -> CoreResult<Vec<AdminUploadRecord>> {
        Err(CoreError::Unsupported(
            "list_admin_uploads is not supported on this metadata store".into(),
        ))
    }

    /// Lists video assets with operational telemetry and stage timings for `/v1/admin/videos`.
    async fn list_admin_videos(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<AdminVideoRecord>> {
        Err(CoreError::Unsupported(
            "list_admin_videos is not supported on this metadata store".into(),
        ))
    }

    /// Lists deletion outbox jobs newest-first for `/v1/admin/deletions`.
    async fn list_admin_deletions(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<DeletionJobRecord>> {
        Err(CoreError::Unsupported(
            "list_admin_deletions is not supported on this metadata store".into(),
        ))
    }

    /// Re-queues a `failed` or `dead_letter` deletion job immediately for `/v1/admin/deletions/{id}/retry`.
    async fn retry_admin_deletion(
        &self,
        _deletion_id: &str,
        _now: DateTime<Utc>,
    ) -> CoreResult<DeletionJobRecord> {
        Err(CoreError::Unsupported(
            "retry_admin_deletion is not supported on this metadata store".into(),
        ))
    }

    /// Lists webhook outbox entries newest-first for `/v1/admin/webhooks/outbox`.
    async fn list_admin_outbox(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        Err(CoreError::Unsupported(
            "list_admin_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Re-queues a `failed` or `delivered` webhook outbox entry for replay.
    async fn replay_admin_outbox(
        &self,
        _outbox_id: &str,
        _now: DateTime<Utc>,
    ) -> CoreResult<WebhookOutboxEntry> {
        Err(CoreError::Unsupported(
            "replay_admin_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Marks an exhausted zombie video as `failed` and enqueues an optional `video.failed` webhook.
    async fn force_fail_exhausted_video(
        &self,
        video_id: &str,
        error_message: &str,
        _updated_at: DateTime<Utc>,
        outbox: Option<&WebhookOutboxEntry>,
    ) -> CoreResult<()> {
        self.transition_video_status_with_outbox(
            video_id,
            VideoStatus::Failed,
            None,
            Some(error_message),
            outbox,
        )
        .await
    }

    /// Acquires a distributed or process-local maintenance leader lock (returns `None` when busy).
    async fn try_acquire_maintenance_leader(
        &self,
        _lock_key: i64,
    ) -> CoreResult<Option<Box<dyn MaintenanceLockGuard>>> {
        Err(CoreError::Unsupported(
            "try_acquire_maintenance_leader is not supported on this metadata store".into(),
        ))
    }

    /// Loads an explicit [`TenantQuotaPolicy`] row for `tenant_id` (`"*"` for global default).
    async fn get_tenant_quota(&self, _tenant_id: &str) -> CoreResult<Option<TenantQuotaPolicy>> {
        Err(CoreError::Unsupported(
            "tenant_quotas registry is not supported on this metadata store".into(),
        ))
    }

    /// Resolves the effective [`TenantQuotaPolicy`] for `tenant_id`, falling back to `"*"` if present.
    async fn resolve_effective_tenant_quota(
        &self,
        tenant_id: Option<&str>,
    ) -> CoreResult<Option<TenantQuotaPolicy>> {
        if let Some(tid) = tenant_id.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(specific) = self.get_tenant_quota(tid).await? {
                return Ok(Some(specific));
            }
        }
        self.get_tenant_quota("*").await
    }

    /// Lists all configured [`TenantQuotaPolicy`] rows ordered by `tenant_id`.
    async fn list_tenant_quotas(&self) -> CoreResult<Vec<TenantQuotaPolicy>> {
        Err(CoreError::Unsupported(
            "tenant_quotas registry is not supported on this metadata store".into(),
        ))
    }

    /// Creates or updates a [`TenantQuotaPolicy`] for `policy.tenant_id`.
    async fn upsert_tenant_quota(
        &self,
        _policy: &TenantQuotaPolicy,
    ) -> CoreResult<TenantQuotaPolicy> {
        Err(CoreError::Unsupported(
            "tenant_quotas registry is not supported on this metadata store".into(),
        ))
    }

    /// Deletes a custom [`TenantQuotaPolicy`] row for `tenant_id`, returning `true` if a row existed.
    async fn delete_tenant_quota(&self, _tenant_id: &str) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "tenant_quotas registry is not supported on this metadata store".into(),
        ))
    }

    /// Computes current storage bytes, active uploads, and active jobs for `tenant_id`.
    async fn get_tenant_usage(&self, _tenant_id: &str) -> CoreResult<TenantUsageSummary> {
        Err(CoreError::Unsupported(
            "tenant usage tracking is not supported on this metadata store".into(),
        ))
    }

    /// Atomically checks the tenant's effective quota and inserts `asset` + `upload` (and optional `idempotency`),
    /// returning `Ok(Some(existing))` on idempotency hit without double-counting quota.
    async fn check_and_reserve_tenant_quota(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: Option<&IdempotencyRecord>,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        match idempotency {
            Some(record) => self.create_video_idempotent(asset, upload, record).await,
            None => {
                self.create_video(asset, upload).await?;
                Ok(None)
            }
        }
    }

    /// Recomputes `tenant_usage_counters.used_storage_bytes` from authoritative active rows.
    async fn reconcile_tenant_usage_counters(&self, _now: DateTime<Utc>) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "reconcile_tenant_usage_counters is not supported on this metadata store".into(),
        ))
    }

    /// Atomically verifies the active worker lease and commits all video completion artifacts,
    /// `VideoStatus::Ready`, and optional `WebhookOutboxEntry` in a single transaction.
    async fn finalize_leased_video_artifacts(
        &self,
        _input: &FinalizeVideoCompletion<'_>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "finalize_leased_video_artifacts is not supported on this metadata store".into(),
        ))
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> VideoRepository for T {
    async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()> {
        MetadataStore::create_video(self, asset, upload).await
    }
    async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset> {
        MetadataStore::get_video(self, video_id).await
    }
    async fn list_videos(&self, limit: u32, offset: u32) -> CoreResult<Vec<VideoAsset>> {
        MetadataStore::list_videos(self, limit, offset).await
    }
    async fn list_videos_scoped(
        &self,
        tenant_id: Option<&str>,
        cursor: Option<&VideoCursor>,
        limit: u32,
        offset: u32,
    ) -> CoreResult<Vec<VideoAsset>> {
        MetadataStore::list_videos_scoped(self, tenant_id, cursor, limit, offset).await
    }
    async fn transition_video_status(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
    ) -> CoreResult<()> {
        MetadataStore::transition_video_status(self, video_id, next, progress_pct, error_message)
            .await
    }
    async fn set_video_stage_progress(
        &self,
        video_id: &str,
        progress_pct: u8,
        stage_detail: Option<&str>,
    ) -> CoreResult<()> {
        MetadataStore::set_video_stage_progress(self, video_id, progress_pct, stage_detail).await
    }
    async fn set_video_metadata(
        &self,
        video_id: &str,
        duration_secs: f64,
        width: u32,
        height: u32,
        has_dash: bool,
    ) -> CoreResult<()> {
        MetadataStore::set_video_metadata(self, video_id, duration_secs, width, height, has_dash)
            .await
    }
    async fn set_storyboard_key(
        &self,
        video_id: &str,
        storyboard_key: Option<&str>,
    ) -> CoreResult<()> {
        MetadataStore::set_storyboard_key(self, video_id, storyboard_key).await
    }
    async fn set_video_encryption_mode(
        &self,
        video_id: &str,
        encryption_mode: &str,
    ) -> CoreResult<()> {
        MetadataStore::set_video_encryption_mode(self, video_id, encryption_mode).await
    }
    async fn save_renditions(&self, video_id: &str, renditions: &[Rendition]) -> CoreResult<()> {
        MetadataStore::save_renditions(self, video_id, renditions).await
    }
    async fn get_renditions(&self, video_id: &str) -> CoreResult<Vec<Rendition>> {
        MetadataStore::get_renditions(self, video_id).await
    }
    async fn finalize_leased_video_artifacts(
        &self,
        input: &FinalizeVideoCompletion<'_>,
    ) -> CoreResult<()> {
        MetadataStore::finalize_leased_video_artifacts(self, input).await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> UploadSessionStore for T {
    async fn get_upload_session(&self, upload_id: &str) -> CoreResult<UploadSession> {
        MetadataStore::get_upload_session(self, upload_id).await
    }
    async fn get_upload_by_video(&self, video_id: &str) -> CoreResult<Option<UploadSession>> {
        MetadataStore::get_upload_by_video(self, video_id).await
    }
    async fn update_upload_offset(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<DateTime<Utc>>,
    ) -> CoreResult<()> {
        MetadataStore::update_upload_offset(self, upload_id, bytes_received, completed_at).await
    }
    async fn acquire_upload_writer(
        &self,
        upload_id: &str,
        expected_offset: u64,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()> {
        MetadataStore::acquire_upload_writer(
            self,
            upload_id,
            expected_offset,
            writer_token,
            lease_secs,
        )
        .await
    }
    async fn renew_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()> {
        MetadataStore::renew_upload_writer(self, upload_id, writer_token, lease_secs).await
    }
    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        MetadataStore::record_upload_chunk(
            self,
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            part,
        )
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
        MetadataStore::record_upload_chunk_with_quota_check(
            self,
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            part,
        )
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
        MetadataStore::commit_upload_chunk_and_release(
            self,
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            completed_at,
            part,
        )
        .await
    }
    async fn release_upload_writer(&self, upload_id: &str, writer_token: &str) -> CoreResult<()> {
        MetadataStore::release_upload_writer(self, upload_id, writer_token).await
    }
    async fn mark_upload_expired(&self, upload_id: &str, writer_token: &str) -> CoreResult<()> {
        MetadataStore::mark_upload_expired(self, upload_id, writer_token).await
    }
    async fn list_upload_parts(&self, upload_id: &str) -> CoreResult<Vec<UploadPartRecord>> {
        MetadataStore::list_upload_parts(self, upload_id).await
    }
    async fn find_expired_uploads(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<UploadSession>> {
        MetadataStore::find_expired_uploads(self, older_than, limit).await
    }
    async fn save_upload_resumption_meta(&self, meta: &UploadResumptionMeta) -> CoreResult<()> {
        MetadataStore::save_upload_resumption_meta(self, meta).await
    }
    async fn get_upload_resumption_meta(
        &self,
        upload_id: &str,
    ) -> CoreResult<Option<UploadResumptionMeta>> {
        MetadataStore::get_upload_resumption_meta(self, upload_id).await
    }
    async fn find_resumable_upload(
        &self,
        tenant_id: &str,
        upload_fingerprint: &str,
        total_bytes: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<Option<UploadSession>> {
        MetadataStore::find_resumable_upload(self, tenant_id, upload_fingerprint, total_bytes, now)
            .await
    }
    async fn touch_upload_activity(
        &self,
        upload_id: &str,
        last_activity_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        MetadataStore::touch_upload_activity(self, upload_id, last_activity_at, expires_at).await
    }
    async fn upsert_multipart_part(&self, part: &UploadPartRecord) -> CoreResult<()> {
        MetadataStore::upsert_multipart_part(self, part).await
    }
    async fn upsert_multipart_parts_batch(&self, parts: &[UploadPartRecord]) -> CoreResult<()> {
        MetadataStore::upsert_multipart_parts_batch(self, parts).await
    }
    async fn list_active_upload_ids(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<String>> {
        MetadataStore::list_active_upload_ids(self, cutoff, now, limit).await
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
        MetadataStore::update_upload_client_progress(
            self,
            upload_id,
            received_bytes,
            progress_pct,
            stage_detail,
            now,
            expires_at,
        )
        .await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> IdempotencyStore for T {
    async fn get_idempotency_record(
        &self,
        tenant_scope: &str,
        idempotency_key: &str,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        MetadataStore::get_idempotency_record(self, tenant_scope, idempotency_key).await
    }
    async fn put_idempotency_record(&self, record: &IdempotencyRecord) -> CoreResult<()> {
        MetadataStore::put_idempotency_record(self, record).await
    }
    async fn create_video_idempotent(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: &IdempotencyRecord,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        MetadataStore::create_video_idempotent(self, asset, upload, idempotency).await
    }
    async fn prune_expired_idempotency_keys(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<u64> {
        MetadataStore::prune_expired_idempotency_keys(self, now, limit).await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> WebhookOutboxStore for T {
    async fn enqueue_webhook_outbox(&self, entry: &WebhookOutboxEntry) -> CoreResult<()> {
        MetadataStore::enqueue_webhook_outbox(self, entry).await
    }
    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        MetadataStore::claim_due_webhook_outbox(self, now, limit).await
    }
    async fn mark_webhook_delivered(&self, id: &str, lease_token: &str) -> CoreResult<bool> {
        MetadataStore::mark_webhook_delivered(self, id, lease_token).await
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
        MetadataStore::reschedule_webhook_outbox(
            self,
            id,
            lease_token,
            attempts,
            next_attempt_at,
            last_error,
            dead_letter,
        )
        .await
    }
    async fn list_admin_outbox(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        MetadataStore::list_admin_outbox(self, status_filter, limit).await
    }
    async fn replay_admin_outbox(
        &self,
        outbox_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<WebhookOutboxEntry> {
        MetadataStore::replay_admin_outbox(self, outbox_id, now).await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> AuditLogStore for T {
    async fn record_audit_event(&self, event: &AuditEvent) -> CoreResult<()> {
        MetadataStore::record_audit_event(self, event).await
    }
    async fn list_audit_events(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AuditEvent>> {
        MetadataStore::list_audit_events(self, tenant_id, limit).await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> DeletionQueueStore for T {
    async fn enqueue_video_deletion(&self, job: &DeletionJobRecord) -> CoreResult<()> {
        MetadataStore::enqueue_video_deletion(self, job).await
    }
    async fn claim_next_deletion_job(
        &self,
        now: DateTime<Utc>,
    ) -> CoreResult<Option<DeletionJobRecord>> {
        MetadataStore::claim_next_deletion_job(self, now).await
    }
    async fn complete_deletion_job_fenced(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        expected_attempts: u32,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        MetadataStore::complete_deletion_job_fenced(
            self,
            job_id,
            video_id,
            reclaimed_bytes,
            expected_attempts,
            finished_at,
        )
        .await
    }
    async fn fail_deletion_job_fenced(
        &self,
        job_id: &str,
        expected_attempts: u32,
        error: &str,
        next_retry_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        MetadataStore::fail_deletion_job_fenced(
            self,
            job_id,
            expected_attempts,
            error,
            next_retry_at,
            updated_at,
        )
        .await
    }
    async fn dead_letter_deletion_job_fenced(
        &self,
        job_id: &str,
        expected_attempts: u32,
        error: &str,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        MetadataStore::dead_letter_deletion_job_fenced(
            self,
            job_id,
            expected_attempts,
            error,
            updated_at,
        )
        .await
    }
    async fn list_admin_deletions(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<DeletionJobRecord>> {
        MetadataStore::list_admin_deletions(self, status_filter, limit).await
    }
    async fn retry_admin_deletion(
        &self,
        deletion_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<DeletionJobRecord> {
        MetadataStore::retry_admin_deletion(self, deletion_id, now).await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> ControlPlaneConfigStore for T {
    async fn list_storage_profiles(&self) -> CoreResult<Vec<StorageProfileRecord>> {
        MetadataStore::list_storage_profiles(self).await
    }
    async fn get_storage_profile(&self, id: &str) -> CoreResult<Option<StorageProfileRecord>> {
        MetadataStore::get_storage_profile(self, id).await
    }
    async fn upsert_storage_profile(
        &self,
        profile: &StorageProfileRecord,
        expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileRecord> {
        MetadataStore::upsert_storage_profile(self, profile, expected_version).await
    }
    async fn set_default_storage_profile(
        &self,
        id: &str,
        tenant_id: Option<&str>,
    ) -> CoreResult<StorageProfileRecord> {
        MetadataStore::set_default_storage_profile(self, id, tenant_id).await
    }
    async fn delete_storage_profile(&self, id: &str) -> CoreResult<bool> {
        MetadataStore::delete_storage_profile(self, id).await
    }
    async fn list_deployment_manifests(
        &self,
        limit: u32,
    ) -> CoreResult<Vec<DeploymentManifestRecord>> {
        MetadataStore::list_deployment_manifests(self, limit).await
    }
    async fn get_deployment_manifest(
        &self,
        version: i64,
    ) -> CoreResult<Option<DeploymentManifestRecord>> {
        MetadataStore::get_deployment_manifest(self, version).await
    }
    async fn get_active_deployment_manifest(&self) -> CoreResult<Option<DeploymentManifestRecord>> {
        MetadataStore::get_active_deployment_manifest(self).await
    }
    async fn save_deployment_manifest(
        &self,
        checksum_sha256: &str,
        manifest_yaml: &str,
        applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        MetadataStore::save_deployment_manifest(self, checksum_sha256, manifest_yaml, applied_by)
            .await
    }
    async fn rollback_deployment_manifest(
        &self,
        version: i64,
        applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        MetadataStore::rollback_deployment_manifest(self, version, applied_by).await
    }
    async fn get_runtime_policy(&self) -> CoreResult<Option<RuntimePolicySnapshot>> {
        MetadataStore::get_runtime_policy(self).await
    }
    async fn upsert_runtime_policy(
        &self,
        policy: &RuntimePolicySnapshot,
    ) -> CoreResult<RuntimePolicySnapshot> {
        MetadataStore::upsert_runtime_policy(self, policy).await
    }
    async fn list_api_keys(&self) -> CoreResult<Vec<ApiKeyRecord>> {
        MetadataStore::list_api_keys(self).await
    }
    async fn create_api_key(&self, record: &ApiKeyRecord) -> CoreResult<()> {
        MetadataStore::create_api_key(self, record).await
    }
    async fn revoke_api_key(&self, id: &str, now: DateTime<Utc>) -> CoreResult<bool> {
        MetadataStore::revoke_api_key(self, id, now).await
    }
    async fn touch_api_key_last_used(&self, id: &str, now: DateTime<Utc>) -> CoreResult<()> {
        MetadataStore::touch_api_key_last_used(self, id, now).await
    }
    async fn get_auth_policy_state(&self) -> CoreResult<Option<AuthPolicyState>> {
        MetadataStore::get_auth_policy_state(self).await
    }
    async fn upsert_auth_policy_state(
        &self,
        policy: &AuthPolicyState,
    ) -> CoreResult<AuthPolicyState> {
        MetadataStore::upsert_auth_policy_state(self, policy).await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> TenantQuotaStore for T {
    async fn get_tenant_quota(&self, tenant_id: &str) -> CoreResult<Option<TenantQuotaPolicy>> {
        MetadataStore::get_tenant_quota(self, tenant_id).await
    }
    async fn resolve_effective_tenant_quota(
        &self,
        tenant_id: Option<&str>,
    ) -> CoreResult<Option<TenantQuotaPolicy>> {
        MetadataStore::resolve_effective_tenant_quota(self, tenant_id).await
    }
    async fn list_tenant_quotas(&self) -> CoreResult<Vec<TenantQuotaPolicy>> {
        MetadataStore::list_tenant_quotas(self).await
    }
    async fn upsert_tenant_quota(
        &self,
        policy: &TenantQuotaPolicy,
    ) -> CoreResult<TenantQuotaPolicy> {
        MetadataStore::upsert_tenant_quota(self, policy).await
    }
    async fn delete_tenant_quota(&self, tenant_id: &str) -> CoreResult<bool> {
        MetadataStore::delete_tenant_quota(self, tenant_id).await
    }
    async fn get_tenant_usage(&self, tenant_id: &str) -> CoreResult<TenantUsageSummary> {
        MetadataStore::get_tenant_usage(self, tenant_id).await
    }
    async fn check_and_reserve_tenant_quota(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: Option<&IdempotencyRecord>,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        MetadataStore::check_and_reserve_tenant_quota(self, asset, upload, idempotency).await
    }
    async fn reconcile_tenant_usage_counters(&self, now: DateTime<Utc>) -> CoreResult<()> {
        MetadataStore::reconcile_tenant_usage_counters(self, now).await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> LeaderElectionStore for T {
    async fn try_acquire_maintenance_leader(
        &self,
        lock_key: i64,
    ) -> CoreResult<Option<Box<dyn MaintenanceLockGuard>>> {
        MetadataStore::try_acquire_maintenance_leader(self, lock_key).await
    }
}

#[async_trait]
impl<T: MetadataStore + ?Sized> WorkerTelemetryStore for T {
    async fn get_admin_overview(&self, now: DateTime<Utc>) -> CoreResult<AdminOverviewSnapshot> {
        MetadataStore::get_admin_overview(self, now).await
    }
    async fn list_admin_jobs(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AdminJobRecord>> {
        MetadataStore::list_admin_jobs(self, status_filter, limit).await
    }
    async fn get_admin_job(&self, job_id: &str) -> CoreResult<Option<AdminJobRecord>> {
        MetadataStore::get_admin_job(self, job_id).await
    }
    async fn retry_admin_job(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        MetadataStore::retry_admin_job(self, job_id, now).await
    }
    async fn cancel_admin_job(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        MetadataStore::cancel_admin_job(self, job_id, now).await
    }
    async fn upsert_worker_heartbeat(&self, worker: &AdminWorkerRecord) -> CoreResult<()> {
        MetadataStore::upsert_worker_heartbeat(self, worker).await
    }
    async fn list_active_workers(
        &self,
        now: DateTime<Utc>,
        stale_after_secs: i64,
        limit: u32,
    ) -> CoreResult<Vec<AdminWorkerRecord>> {
        MetadataStore::list_active_workers(self, now, stale_after_secs, limit).await
    }
    async fn append_execution_log(&self, entry: &ExecutionLogEntry) -> CoreResult<()> {
        MetadataStore::append_execution_log(self, entry).await
    }
    async fn list_execution_logs(
        &self,
        filter: &ExecutionLogFilter,
    ) -> CoreResult<Vec<ExecutionLogEntry>> {
        MetadataStore::list_execution_logs(self, filter).await
    }
    async fn prune_execution_logs(&self, cutoff: DateTime<Utc>) -> CoreResult<u64> {
        MetadataStore::prune_execution_logs(self, cutoff).await
    }
    async fn record_video_stage_timing(
        &self,
        video_id: &str,
        stage: &str,
        duration_ms: u64,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        MetadataStore::record_video_stage_timing(self, video_id, stage, duration_ms, updated_at)
            .await
    }
    async fn get_video_stage_timings(&self, video_id: &str) -> CoreResult<String> {
        MetadataStore::get_video_stage_timings(self, video_id).await
    }
    async fn list_admin_uploads(
        &self,
        status_filter: Option<&str>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> CoreResult<Vec<AdminUploadRecord>> {
        MetadataStore::list_admin_uploads(self, status_filter, limit, now).await
    }
    async fn list_admin_videos(
        &self,
        status_filter: Option<&str>,
        limit: u32,
    ) -> CoreResult<Vec<AdminVideoRecord>> {
        MetadataStore::list_admin_videos(self, status_filter, limit).await
    }
}
