//! Dedicated asynchronous deletion sub-service reclaiming video & upload artifacts reliably.

use std::sync::Arc;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use stream_core::{
    new_id, AuditEvent, CoreError, CoreResult, DeletionJobRecord, ExecutionLogEntry, MetadataStore,
    MetricsRecorder, StorageKeys, StorageResolver,
};
use tracing::{info, warn};

/// Exponential backoff base delay (5s -> 10s -> 20s -> ... capped at 1h).
const DELETION_BACKOFF_BASE_SECS: i64 = 5;
const DELETION_BACKOFF_CAP_SECS: i64 = 3600;

/// Default maximum deletion retries before moving a job into `dead_letter`.
const DEFAULT_DELETION_MAX_RETRIES: u32 = 12;

/// Single-responsibility asynchronous deletion sub-service consuming `deletion_jobs`.
#[derive(Clone)]
pub struct VideoDeletionSubService {
    metadata: Arc<dyn MetadataStore>,
    storage_resolver: Arc<dyn StorageResolver>,
    metrics: Arc<dyn MetricsRecorder>,
    max_retries: u32,
}

impl VideoDeletionSubService {
    pub fn new(
        metadata: Arc<dyn MetadataStore>,
        storage_resolver: Arc<dyn StorageResolver>,
        metrics: Arc<dyn MetricsRecorder>,
    ) -> Self {
        Self {
            metadata,
            storage_resolver,
            metrics,
            max_retries: DEFAULT_DELETION_MAX_RETRIES,
        }
    }

    /// Configures maximum retry attempts before moving failed deletion jobs to `dead_letter`.
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries.max(1);
        self
    }

    /// Processes all due deletion outbox jobs up to `max_jobs` in one sweep.
    pub async fn drain_due_jobs(&self, max_jobs: usize) -> CoreResult<u64> {
        let mut completed = 0u64;
        for _ in 0..max_jobs.max(1) {
            let now = Utc::now();
            match self.process_next_job(now).await? {
                Some(_) => completed = completed.saturating_add(1),
                None => break,
            }
        }
        Ok(completed)
    }

    /// Claims and executes one due deletion outbox job, scheduling retry backoff on failure.
    pub async fn process_next_job(
        &self,
        now: DateTime<Utc>,
    ) -> CoreResult<Option<DeletionJobRecord>> {
        let Some(job) = self.metadata.claim_next_deletion_job(now).await? else {
            return Ok(None);
        };

        match self.execute_purge(&job).await {
            Ok(reclaimed_bytes) => {
                self.metadata
                    .complete_deletion_job_fenced(
                        &job.id,
                        &job.video_id,
                        reclaimed_bytes,
                        job.attempts,
                        now,
                    )
                    .await?;
                self.metrics
                    .record_deletion_job("completed", reclaimed_bytes);
                let _ = self
                    .metadata
                    .record_audit_event(&AuditEvent {
                        id: new_id(),
                        occurred_at: now,
                        actor_subject: Some("worker-deletion-subservice".to_string()),
                        actor_role: "worker".to_string(),
                        tenant_id: job.tenant_id.clone(),
                        action: "video.deleted".to_string(),
                        target_type: "video".to_string(),
                        target_id: Some(job.video_id.clone()),
                        outcome: "ok".to_string(),
                        source_ip: None,
                        metadata_json: Some(
                            serde_json::json!({ "reclaimed_bytes": reclaimed_bytes }).to_string(),
                        ),
                    })
                    .await;
                info!(
                    job_id = %job.id,
                    video_id = %job.video_id,
                    reclaimed_bytes,
                    "video deletion subservice purged artifacts cleanly"
                );
                let _ = self
                    .metadata
                    .append_execution_log(&ExecutionLogEntry {
                        id: new_id(),
                        occurred_at: now,
                        level: "INFO".to_string(),
                        component: "deletion".to_string(),
                        target: "stream_worker::deletion".to_string(),
                        video_id: Some(job.video_id.clone()),
                        job_id: Some(job.id.clone()),
                        upload_id: job.upload_id.clone(),
                        worker_id: None,
                        stage: Some("deletion".to_string()),
                        message: format!(
                            "purged video storage artifacts cleanly (reclaimed {reclaimed_bytes} bytes)"
                        ),
                        details_json: None,
                    })
                    .await;
            }
            Err(err) => {
                let err_msg = err.to_string();
                if job.attempts >= self.max_retries {
                    warn!(
                        job_id = %job.id,
                        video_id = %job.video_id,
                        attempts = job.attempts,
                        max_retries = self.max_retries,
                        error = %err_msg,
                        "video deletion job exhausted retries; moving to dead_letter"
                    );
                    self.metadata
                        .dead_letter_deletion_job_fenced(&job.id, job.attempts, &err_msg, now)
                        .await?;
                    self.metrics.record_deletion_job("dead_letter", 0);
                    let _ = self
                        .metadata
                        .append_execution_log(&ExecutionLogEntry {
                            id: new_id(),
                            occurred_at: now,
                            level: "ERROR".to_string(),
                            component: "deletion".to_string(),
                            target: "stream_worker::deletion".to_string(),
                            video_id: Some(job.video_id.clone()),
                            job_id: Some(job.id.clone()),
                            upload_id: job.upload_id.clone(),
                            worker_id: None,
                            stage: Some("deletion_dead_letter".to_string()),
                            message: format!(
                                "deletion dead-lettered after {} attempts: {err_msg}",
                                job.attempts
                            ),
                            details_json: None,
                        })
                        .await;
                    let _ = self
                        .metadata
                        .record_audit_event(&AuditEvent {
                            id: new_id(),
                            occurred_at: now,
                            actor_subject: Some("worker-deletion-subservice".to_string()),
                            actor_role: "worker".to_string(),
                            tenant_id: job.tenant_id.clone(),
                            action: "video.deletion_dead_letter".to_string(),
                            target_type: "video".to_string(),
                            target_id: Some(job.video_id.clone()),
                            outcome: "error".to_string(),
                            source_ip: None,
                            metadata_json: Some(
                                serde_json::json!({
                                    "attempts": job.attempts,
                                    "max_retries": self.max_retries,
                                    "error": err_msg,
                                })
                                .to_string(),
                            ),
                        })
                        .await;
                } else {
                    let shift = job.attempts.saturating_sub(1).min(10);
                    let delay_secs = DELETION_BACKOFF_BASE_SECS
                        .saturating_mul(1i64 << shift)
                        .min(DELETION_BACKOFF_CAP_SECS);
                    let next_retry = now + ChronoDuration::seconds(delay_secs);
                    warn!(
                        job_id = %job.id,
                        video_id = %job.video_id,
                        attempts = job.attempts,
                        delay_secs,
                        error = %err_msg,
                        "video deletion job failed transiently; scheduling exponential backoff"
                    );
                    self.metadata
                        .fail_deletion_job_fenced(&job.id, job.attempts, &err_msg, next_retry, now)
                        .await?;
                    self.metrics.record_deletion_job("failed", 0);
                    let _ = self
                        .metadata
                        .append_execution_log(&ExecutionLogEntry {
                            id: new_id(),
                            occurred_at: now,
                            level: "WARN".to_string(),
                            component: "deletion".to_string(),
                            target: "stream_worker::deletion".to_string(),
                            video_id: Some(job.video_id.clone()),
                            job_id: Some(job.id.clone()),
                            upload_id: job.upload_id.clone(),
                            worker_id: None,
                            stage: Some("deletion_retry".to_string()),
                            message: format!(
                                "deletion attempt {} failed; retry in {delay_secs}s: {err_msg}",
                                job.attempts
                            ),
                            details_json: None,
                        })
                        .await;
                }
            }
        }

        Ok(Some(job))
    }

    async fn execute_purge(&self, job: &DeletionJobRecord) -> CoreResult<u64> {
        let storage = match self
            .storage_resolver
            .resolve_internal(&job.storage_location)
        {
            Ok(storage) => storage,
            Err(_) => {
                let _ = self.storage_resolver.sync_from_store().await;
                self.storage_resolver
                    .resolve_internal(&job.storage_location)?
            }
        };
        let mut reclaimed: u64 = 0;

        if let (Some(upload_id), Some(mp_id)) = (&job.upload_id, &job.multipart_upload_id) {
            if let Ok(session) = self.metadata.get_upload_session(upload_id).await {
                if let Err(err) = storage
                    .abort_multipart_upload_by_key(&session.target_key, mp_id)
                    .await
                {
                    if !matches!(err, CoreError::NotFound(_)) {
                        return Err(err);
                    }
                }
            }
        }

        let video_prefix = StorageKeys::video_root(&job.video_id)?;
        match storage.delete_prefix_reclaimed_bytes(&video_prefix).await {
            Ok(bytes) => reclaimed = reclaimed.saturating_add(bytes),
            Err(CoreError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }

        if let Some(ref upload_id) = job.upload_id {
            if let Ok(upload_prefix) = StorageKeys::upload_prefix(upload_id) {
                match storage.delete_prefix_reclaimed_bytes(&upload_prefix).await {
                    Ok(bytes) => reclaimed = reclaimed.saturating_add(bytes),
                    Err(CoreError::NotFound(_)) => {}
                    Err(err) => return Err(err),
                }
            }
        }

        Ok(reclaimed)
    }
}
