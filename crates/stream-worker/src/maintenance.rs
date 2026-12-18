//! Leader-elected distributed maintenance coordinator running in both API and Worker modes
//! so zombie lease recovery, deletions, outbox webhooks, expired uploads, and log pruning
//! continue working seamlessly even in split serverless topologies (`api` + `worker-http`).

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use stream_core::{
    new_id, AppConfig, ClusterControlBus, ClusterEvent, ComputeDispatchRequest, CoreError,
    CoreResult, ExecutionLogEntry, JobDispatcherPort, JobQueue, MetadataStore, MetricsRecorder,
    StorageKeys, StorageResolver, UploadHandle, VideoStatus, WebhookEvent, WebhookNotifier,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::deletion::VideoDeletionSubService;
use crate::orchestrator::{build_webhook_outbox_entry, DEFAULT_EXPIRED_UPLOAD_BATCH_LIMIT};
use crate::outbox::OutboxDispatcher;

/// Stable PostgreSQL advisory lock key / mutex identifier for cluster maintenance sweeps.
pub const MAINTENANCE_LEADER_LOCK_ID: i64 = 0x5354_5245_414d_4d01;

const FAST_SWEEP_INTERVAL_SECS: u64 = 15;
const SLOW_SWEEP_INTERVAL_SECS: u64 = 60;
const LOG_PRUNE_INTERVAL_SECS: u64 = 300;
const EXECUTION_LOG_RETENTION_DAYS: i64 = 14;

/// Coordinates leader-elected background maintenance across API and Worker server modes.
#[derive(Clone)]
pub struct MaintenanceCoordinator {
    config: AppConfig,
    metadata: Arc<dyn MetadataStore>,
    queue: Arc<dyn JobQueue>,
    storage_resolver: Arc<dyn StorageResolver>,
    metrics: Arc<dyn MetricsRecorder>,
    outbox: OutboxDispatcher,
    control_bus: Option<Arc<dyn ClusterControlBus>>,
    dispatch_bridge: Option<Arc<dyn JobDispatcherPort>>,
}

impl MaintenanceCoordinator {
    /// Creates a [`MaintenanceCoordinator`] using explicit core ports (safe in `ServerMode::Api` without FFmpeg).
    pub fn new(
        config: AppConfig,
        metadata: Arc<dyn MetadataStore>,
        queue: Arc<dyn JobQueue>,
        storage_resolver: Arc<dyn StorageResolver>,
        webhook: Arc<dyn WebhookNotifier>,
        metrics: Arc<dyn MetricsRecorder>,
    ) -> Self {
        let outbox = OutboxDispatcher::new(Arc::clone(&metadata), webhook)
            .with_metrics(Arc::clone(&metrics));
        Self {
            config,
            metadata,
            queue,
            storage_resolver,
            metrics,
            outbox,
            control_bus: None,
            dispatch_bridge: None,
        }
    }

    pub fn with_control_bus(mut self, bus: Arc<dyn ClusterControlBus>) -> Self {
        self.control_bus = Some(bus);
        self
    }

    pub fn with_dispatch_bridge(self, bridge: Arc<dyn JobDispatcherPort>) -> Self {
        self.with_dispatcher(bridge)
    }

    pub fn with_dispatcher(mut self, dispatcher: Arc<dyn JobDispatcherPort>) -> Self {
        self.dispatch_bridge = Some(dispatcher);
        self
    }

    /// Returns whether a compute dispatch bridge is attached for split-plane wakeup.
    pub fn has_dispatcher(&self) -> bool {
        self.dispatch_bridge.is_some()
    }

    /// Reclaims expired leases with remaining retries and dead-letters exhausted zombie tasks.
    pub async fn run_zombie_lease_sweep(&self) -> CoreResult<u64> {
        let now = Utc::now();
        let report = self
            .queue
            .reclaim_or_deadletter_expired_leases(now, 0)
            .await?;

        let dispatch_policy = if !report.requeued.is_empty() && self.dispatch_bridge.is_some() {
            match self.metadata.get_runtime_policy().await {
                Ok(Some(policy)) => Some(policy.dispatch),
                _ => Some(stream_core::DispatchPolicySpec::default()),
            }
        } else {
            None
        };
        let should_dispatch = dispatch_policy
            .as_ref()
            .is_some_and(|p| !p.worker_executor.trim().eq_ignore_ascii_case("none"));

        for (job_id, video_id) in &report.requeued {
            warn!(
                job_id = %job_id,
                video_id = %video_id,
                "reclaimed expired worker lease back to pending queue"
            );
            let _ = self
                .metadata
                .append_execution_log(&ExecutionLogEntry {
                    id: new_id(),
                    occurred_at: now,
                    level: "WARN".to_string(),
                    component: "maintenance".to_string(),
                    target: "stream_worker::maintenance".to_string(),
                    video_id: Some(video_id.clone()),
                    job_id: Some(job_id.clone()),
                    upload_id: None,
                    worker_id: None,
                    stage: Some("lease_recovery".to_string()),
                    message: "worker lease expired; job re-queued for retry".to_string(),
                    details_json: None,
                })
                .await;

            if should_dispatch {
                if let (Some(ref bridge), Some(ref policy), Ok(video)) = (
                    &self.dispatch_bridge,
                    &dispatch_policy,
                    self.metadata.get_video(video_id).await,
                ) {
                    bridge.notify_job_enqueued(
                        policy.clone(),
                        ComputeDispatchRequest {
                            job_id: job_id.clone(),
                            video_id: video_id.clone(),
                            storage_location: video.storage_location,
                            tenant_id: video.tenant_id,
                            attempt: None,
                            dispatch_generation: report.requeued_generations.get(job_id).copied(),
                        },
                    );
                }
            }
        }

        for (job_id, video_id, reason) in &report.dead_lettered {
            warn!(
                job_id = %job_id,
                video_id = %video_id,
                reason = %reason,
                "dead-lettered zombie job after max attempts"
            );
            let webhook_url = self
                .metadata
                .get_video(video_id)
                .await
                .ok()
                .and_then(|v| v.webhook_url);
            let outbox_entry = build_webhook_outbox_entry(
                &self.config,
                WebhookEvent::failed(video_id, reason, webhook_url),
            );
            if let Err(err) = self
                .metadata
                .force_fail_exhausted_video(video_id, reason, now, outbox_entry.as_ref())
                .await
            {
                warn!(
                    job_id = %job_id,
                    video_id = %video_id,
                    error = %err,
                    "failed persisting zombie dead-letter outbox state"
                );
            }
            let _ = self
                .metadata
                .append_execution_log(&ExecutionLogEntry {
                    id: new_id(),
                    occurred_at: now,
                    level: "ERROR".to_string(),
                    component: "maintenance".to_string(),
                    target: "stream_worker::maintenance".to_string(),
                    video_id: Some(video_id.clone()),
                    job_id: Some(job_id.clone()),
                    upload_id: None,
                    worker_id: None,
                    stage: Some("dead_letter".to_string()),
                    message: reason.clone(),
                    details_json: None,
                })
                .await;
        }

        if !report.dead_lettered.is_empty() {
            let _ = self.outbox.dispatch_due_once().await;
        }

        Ok((report.requeued.len() + report.dead_lettered.len()) as u64)
    }

    /// Executes due asynchronous deletion jobs.
    pub async fn run_deletion_sweep(&self) -> CoreResult<u64> {
        let (batch_size, max_retries) = match self.metadata.get_runtime_policy().await {
            Ok(Some(policy)) => (
                policy.retention.deletion_batch_size.clamp(1, 5_000),
                policy.retention.deletion_max_retries.max(1),
            ),
            _ => (16usize, 12u32),
        };
        let deletion_svc = VideoDeletionSubService::new(
            Arc::clone(&self.metadata),
            Arc::clone(&self.storage_resolver),
            Arc::clone(&self.metrics),
        )
        .with_max_retries(max_retries);
        deletion_svc.drain_due_jobs(batch_size).await
    }

    /// Dispatches due webhook outbox entries.
    pub async fn run_outbox_sweep(&self) -> CoreResult<usize> {
        self.outbox.dispatch_due_once().await
    }

    /// Reaps expired incomplete upload sessions and orphan staging prefixes.
    pub async fn run_expired_upload_sweep(&self) -> CoreResult<u64> {
        cleanup_expired_uploads_with(
            &self.config,
            &*self.metadata,
            &*self.storage_resolver,
            &*self.metrics,
            Some(&self.outbox),
        )
        .await
    }

    /// Runs leader-elected periodic maintenance until `shutdown` is cancelled.
    pub async fn run_loop(&self, shutdown: CancellationToken) {
        let wake_deletions = Arc::new(Notify::new());
        let wake_outbox = Arc::new(Notify::new());
        let bus_task = self.control_bus.as_ref().map(|bus| {
            let mut rx = bus.subscribe();
            let wake_del = Arc::clone(&wake_deletions);
            let wake_ob = Arc::clone(&wake_outbox);
            let resolver = Arc::clone(&self.storage_resolver);
            let token = shutdown.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = token.cancelled() => break,
                        res = rx.recv() => match res {
                            Ok(ClusterEvent::VideoCancelled { .. }) => {
                                wake_del.notify_one();
                            }
                            Ok(ClusterEvent::VideoInvalidated { .. }) => {
                                wake_ob.notify_one();
                            }
                            Ok(ClusterEvent::StorageProfileChanged { .. })
                            | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                let _ = resolver.sync_from_store().await;
                            }
                            Ok(ClusterEvent::ControlBusResynced) => {
                                let _ = resolver.sync_from_store().await;
                                wake_del.notify_one();
                                wake_ob.notify_one();
                            }
                            Ok(_) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            })
        });

        let mut fast_ticker = tokio::time::interval(Duration::from_secs(FAST_SWEEP_INTERVAL_SECS));
        fast_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let slow_interval = Duration::from_secs(SLOW_SWEEP_INTERVAL_SECS);
        let log_interval = Duration::from_secs(LOG_PRUNE_INTERVAL_SECS);
        let mut next_slow_at = tokio::time::Instant::now() + slow_interval;
        let mut next_log_prune_at = tokio::time::Instant::now() + log_interval;

        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = wake_deletions.notified() => {
                    if let Err(err) = self.run_deletion_sweep().await {
                        warn!(error = %err, "event-driven deletion sweep failed");
                    }
                }
                _ = wake_outbox.notified() => {
                    if let Err(err) = self.run_outbox_sweep().await {
                        warn!(error = %err, "event-driven outbox sweep failed");
                    }
                }
                _ = fast_ticker.tick() => {
                    let guard = match self
                        .metadata
                        .try_acquire_maintenance_leader(MAINTENANCE_LEADER_LOCK_ID)
                        .await
                    {
                        Ok(Some(g)) => g,
                        Ok(None) => continue,
                        Err(err) => {
                            warn!(error = %err, "failed checking maintenance leader lock");
                            continue;
                        }
                    };

                    if let Err(err) = self.run_zombie_lease_sweep().await {
                        warn!(error = %err, "zombie lease reaper sweep failed");
                    }
                    if let Err(err) = self.run_deletion_sweep().await {
                        warn!(error = %err, "maintenance deletion sweep failed");
                    }
                    if let Err(err) = self.run_outbox_sweep().await {
                        warn!(error = %err, "maintenance outbox sweep failed");
                    }

                    let now_inst = tokio::time::Instant::now();
                    if now_inst >= next_slow_at {
                        next_slow_at = now_inst + slow_interval;
                        if let Err(err) = self.run_expired_upload_sweep().await {
                            warn!(error = %err, "expired upload reaper sweep failed");
                        }
                        if let Err(err) = self
                            .metadata
                            .prune_expired_idempotency_keys(Utc::now(), 500)
                            .await
                        {
                            warn!(error = %err, "idempotency key pruning failed");
                        }
                        if let Err(err) = self
                            .metadata
                            .reconcile_tenant_usage_counters(Utc::now())
                            .await
                        {
                            warn!(error = %err, "tenant usage counter reconciliation failed");
                        }
                    }

                    if now_inst >= next_log_prune_at {
                        next_log_prune_at = now_inst + log_interval;
                        let cutoff =
                            Utc::now() - chrono::Duration::days(EXECUTION_LOG_RETENTION_DAYS);
                        if let Err(err) = self.metadata.prune_execution_logs(cutoff).await {
                            warn!(error = %err, "execution_logs retention pruning failed");
                        }
                    }

                    guard.release().await;
                }
            }
        }

        if let Some(h) = bus_task {
            let _ = h.await;
        }
    }
}

/// Shared expired-upload and orphan-prefix reaper used by both [`PipelineOrchestrator`]
/// and [`MaintenanceCoordinator`].
pub async fn cleanup_expired_uploads_with(
    config: &AppConfig,
    metadata: &dyn MetadataStore,
    storage_resolver: &dyn StorageResolver,
    metrics: &dyn MetricsRecorder,
    outbox: Option<&OutboxDispatcher>,
) -> CoreResult<u64> {
    let retention_secs = match metadata.get_runtime_policy().await {
        Ok(Some(policy)) => policy.retention.upload_retention_secs.max(60),
        _ => config.server.upload_expiry_secs,
    };
    let expiry_secs = i64::try_from(retention_secs).unwrap_or(i64::MAX);
    let now_ts = Utc::now();
    let cutoff = now_ts - chrono::Duration::seconds(expiry_secs);
    let expired = metadata
        .find_expired_uploads(cutoff, DEFAULT_EXPIRED_UPLOAD_BATCH_LIMIT)
        .await?;

    let mut cleaned: u64 = 0;
    for session in expired {
        let reaper_token = new_id();
        match metadata
            .acquire_upload_writer(&session.id, session.received_bytes, &reaper_token, 60)
            .await
        {
            Ok(()) => {}
            Err(CoreError::Conflict(_) | CoreError::NotFound(_)) => continue,
            Err(err) => {
                warn!(
                    upload_id = %session.id,
                    video_id = %session.video_id,
                    error = %err,
                    "failed to lock expired upload session for reaping"
                );
                continue;
            }
        }

        let video = match metadata.get_video(&session.video_id).await {
            Ok(v) => v,
            Err(CoreError::NotFound(_)) => {
                let _ = metadata
                    .release_upload_writer(&session.id, &reaper_token)
                    .await;
                continue;
            }
            Err(err) => {
                warn!(
                    upload_id = %session.id,
                    video_id = %session.video_id,
                    error = %err,
                    "failed to load video for expired upload session"
                );
                let _ = metadata
                    .release_upload_writer(&session.id, &reaper_token)
                    .await;
                continue;
            }
        };

        if video.status != VideoStatus::Uploading {
            let _ = metadata
                .release_upload_writer(&session.id, &reaper_token)
                .await;
            continue;
        }

        let storage = match storage_resolver
            .resolve_for_tenant(&video.storage_location, video.tenant_id.as_deref())
        {
            Ok(storage) => storage,
            Err(err) => {
                warn!(
                    upload_id = %session.id,
                    video_id = %session.video_id,
                    storage_location = %video.storage_location,
                    error = %err,
                    "failed to resolve storage backend for expired upload cleanup"
                );
                let _ = metadata
                    .release_upload_writer(&session.id, &reaper_token)
                    .await;
                continue;
            }
        };

        let handle = UploadHandle {
            upload_id: session.id.clone(),
            target_key: session.target_key.clone(),
            backend_upload_id: session.storage_upload_id.clone(),
        };
        let mut storage_ok = true;
        if let Ok(Some(meta)) = metadata.get_upload_resumption_meta(&session.id).await {
            if let Some(ref mp_id) = meta.multipart_upload_id {
                if let Err(err) = storage
                    .abort_multipart_upload_by_key(&session.target_key, mp_id)
                    .await
                {
                    if !matches!(err, CoreError::NotFound(_)) {
                        warn!(
                            upload_id = %session.id,
                            multipart_upload_id = %mp_id,
                            error = %err,
                            "failed to abort expired multipart upload; will retry on next sweep"
                        );
                        storage_ok = false;
                    }
                }
            }
        }
        if storage_ok {
            if let Err(err) = storage.abort_upload(&handle).await {
                if !matches!(err, CoreError::NotFound(_)) {
                    warn!(
                        upload_id = %session.id,
                        video_id = %session.video_id,
                        error = %err,
                        "failed to abort expired upload storage handle; will retry on next sweep"
                    );
                    storage_ok = false;
                }
            }
        }
        if storage_ok {
            if let Ok(upload_prefix) = StorageKeys::upload_prefix(&session.id) {
                if let Err(err) = storage.delete_prefix(&upload_prefix).await {
                    if !matches!(err, CoreError::NotFound(_)) {
                        warn!(
                            upload_id = %session.id,
                            prefix = %upload_prefix,
                            error = %err,
                            "failed to delete expired upload staging prefix; will retry on next sweep"
                        );
                        storage_ok = false;
                    }
                }
            }
        }
        if storage_ok {
            if let Ok(video_root) = StorageKeys::video_root(&session.video_id) {
                if let Err(err) = storage.delete_prefix(&video_root).await {
                    if !matches!(err, CoreError::NotFound(_)) {
                        warn!(
                            video_id = %session.video_id,
                            prefix = %video_root,
                            error = %err,
                            "failed to delete expired upload video root prefix; will retry on next sweep"
                        );
                        storage_ok = false;
                    }
                }
            }
        }

        if !storage_ok {
            let _ = metadata
                .release_upload_writer(&session.id, &reaper_token)
                .await;
            continue;
        }

        match metadata
            .mark_upload_expired(&session.id, &reaper_token)
            .await
        {
            Ok(()) => {
                cleaned += 1;
                metrics.record_expired_upload_reaped();
                info!(
                    upload_id = %session.id,
                    video_id = %session.video_id,
                    "reaped expired incomplete upload"
                );
                let _ = metadata
                    .append_execution_log(&ExecutionLogEntry {
                        id: new_id(),
                        occurred_at: Utc::now(),
                        level: "WARN".to_string(),
                        component: "maintenance".to_string(),
                        target: "stream_worker::maintenance".to_string(),
                        video_id: Some(session.video_id.clone()),
                        job_id: None,
                        upload_id: Some(session.id.clone()),
                        worker_id: None,
                        stage: Some("upload_expired".to_string()),
                        message: "expired incomplete upload reaped and cleaned".to_string(),
                        details_json: None,
                    })
                    .await;
            }
            Err(
                CoreError::InvalidState { .. } | CoreError::NotFound(_) | CoreError::Conflict(_),
            ) => {
                let _ = metadata
                    .release_upload_writer(&session.id, &reaper_token)
                    .await;
            }
            Err(err) => {
                warn!(
                    upload_id = %session.id,
                    video_id = %session.video_id,
                    error = %err,
                    "failed to mark expired upload session failed"
                );
                let _ = metadata
                    .release_upload_writer(&session.id, &reaper_token)
                    .await;
            }
        }
    }

    if cleaned > 0 {
        if let Some(dispatcher) = outbox {
            if let Err(err) = dispatcher.dispatch_due_once().await {
                warn!(error = %err, "immediate outbox dispatch after upload expiration sweep failed");
            }
        }
    }

    let stale_secs = match metadata.get_runtime_policy().await {
        Ok(Some(policy)) => policy.retention.upload_retention_secs.max(60),
        _ => config.server.upload_expiry_secs.max(60),
    };
    const ACTIVE_UPLOAD_GUARD_LIMIT: u32 = 10_000;
    let active_cutoff =
        Utc::now() - chrono::Duration::seconds(i64::try_from(stale_secs).unwrap_or(i64::MAX));
    match metadata
        .list_active_upload_ids(active_cutoff, Utc::now(), ACTIVE_UPLOAD_GUARD_LIMIT)
        .await
    {
        Ok(active_ids) if active_ids.len() < ACTIVE_UPLOAD_GUARD_LIMIT as usize => {
            let protected_prefixes: Vec<String> = active_ids
                .iter()
                .filter_map(|id| StorageKeys::upload_prefix(id).ok())
                .collect();
            for target in storage_resolver.status().available_targets {
                if let Ok(storage) = storage_resolver.resolve_internal(&target) {
                    if let Ok(extra) = storage
                        .cleanup_stale_staging_excluding(stale_secs, &protected_prefixes)
                        .await
                    {
                        cleaned = cleaned.saturating_add(extra);
                    }
                }
            }
        }
        Ok(_) => {
            warn!("active upload guard saturated (>= 10000); skipping stale upload prefix sweep");
        }
        Err(err) => {
            warn!(error = %err, "failed listing active uploads; skipping stale upload prefix sweep");
        }
    }

    Ok(cleaned)
}
