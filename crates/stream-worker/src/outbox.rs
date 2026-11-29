//! Transactional webhook outbox dispatcher for crash-safe webhook delivery and retries.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::StreamExt;
use stream_core::{
    CoreResult, MetadataStore, MetricsRecorder, NoopMetricsRecorder, WebhookEvent, WebhookNotifier,
    WebhookOutboxEntry,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

pub const DEFAULT_OUTBOX_MAX_ATTEMPTS: u32 = 8;
const DEFAULT_OUTBOX_BATCH_LIMIT: u32 = 25;
const DEFAULT_OUTBOX_CONCURRENCY: usize = 8;
const DEFAULT_OUTBOX_POLL_INTERVAL_SECS: u64 = 2;
const DEFAULT_OUTBOX_BASE_BACKOFF_SECS: u64 = 5;
const MAX_OUTBOX_BACKOFF_SECS: u64 = 900;

/// Background and on-demand dispatcher delivering persisted [`WebhookOutboxEntry`] rows.
#[derive(Clone)]
pub struct OutboxDispatcher {
    metadata: Arc<dyn MetadataStore>,
    webhook: Arc<dyn WebhookNotifier>,
    metrics: Arc<dyn MetricsRecorder>,
    wake: Arc<Notify>,
    batch_limit: u32,
    poll_interval: Duration,
    base_backoff_secs: u64,
}

impl OutboxDispatcher {
    /// Creates an [`OutboxDispatcher`] with production polling and backoff defaults.
    pub fn new(metadata: Arc<dyn MetadataStore>, webhook: Arc<dyn WebhookNotifier>) -> Self {
        Self {
            metadata,
            webhook,
            metrics: Arc::new(NoopMetricsRecorder),
            wake: Arc::new(Notify::new()),
            batch_limit: DEFAULT_OUTBOX_BATCH_LIMIT,
            poll_interval: Duration::from_secs(DEFAULT_OUTBOX_POLL_INTERVAL_SECS),
            base_backoff_secs: DEFAULT_OUTBOX_BASE_BACKOFF_SECS,
        }
    }

    /// Creates an [`OutboxDispatcher`] with custom polling interval and base retry backoff.
    pub fn with_timing(
        metadata: Arc<dyn MetadataStore>,
        webhook: Arc<dyn WebhookNotifier>,
        poll_interval: Duration,
        base_backoff_secs: u64,
    ) -> Self {
        Self {
            metadata,
            webhook,
            metrics: Arc::new(NoopMetricsRecorder),
            wake: Arc::new(Notify::new()),
            batch_limit: DEFAULT_OUTBOX_BATCH_LIMIT,
            poll_interval,
            base_backoff_secs,
        }
    }

    /// Attaches a [`MetricsRecorder`] for webhook outbox delivery/retry counters.
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Wakes the background dispatcher loop immediately after committing a new outbox event.
    pub fn notify_wake(&self) {
        self.wake.notify_one();
    }

    /// Claims and attempts delivery for up to `batch_limit` due outbox entries once.
    pub async fn dispatch_due_once(&self) -> CoreResult<usize> {
        self.dispatch_due_once_counts()
            .await
            .map(|(_, delivered)| delivered)
    }

    async fn dispatch_due_once_counts(&self) -> CoreResult<(usize, usize)> {
        let due = self
            .metadata
            .claim_due_webhook_outbox(Utc::now(), self.batch_limit)
            .await?;
        let claimed = due.len();
        if claimed == 0 {
            return Ok((0, 0));
        }

        let mut results = futures_util::stream::iter(due.into_iter().map(|entry| {
            let dispatcher = self.clone();
            async move { dispatcher.deliver_entry(&entry).await }
        }))
        .buffer_unordered(DEFAULT_OUTBOX_CONCURRENCY);

        let mut delivered = 0usize;
        while let Some(ok) = results.next().await {
            if ok {
                delivered += 1;
            }
        }
        Ok((claimed, delivered))
    }

    /// Continuously polls and delivers due outbox events until `shutdown` is cancelled.
    pub async fn run_loop(&self, shutdown: CancellationToken) {
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            let claimed = match self.dispatch_due_once_counts().await {
                Ok((claimed, _)) => claimed,
                Err(err) => {
                    warn!(error = %err, "webhook outbox dispatch pass failed");
                    0
                }
            };

            if claimed >= self.batch_limit as usize {
                tokio::task::yield_now().await;
                continue;
            }

            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(self.poll_interval) => {}
            }
        }
    }

    async fn deliver_entry(&self, entry: &WebhookOutboxEntry) -> bool {
        let lease_token = entry.lease_token.as_deref().unwrap_or("");
        let event = match serde_json::from_str::<WebhookEvent>(&entry.payload_json) {
            Ok(mut ev) => {
                if ev.override_url.is_none() && !entry.target_url.trim().is_empty() {
                    ev.override_url = Some(entry.target_url.clone());
                }
                ev
            }
            Err(err) => {
                let err_msg = format!("corrupt outbox payload JSON: {err}");
                self.metrics.record_webhook_outbox("dead_letter");
                let _ = self
                    .metadata
                    .reschedule_webhook_outbox(
                        &entry.id,
                        lease_token,
                        entry.attempts.saturating_add(1),
                        Utc::now(),
                        &err_msg,
                        true,
                    )
                    .await;
                return false;
            }
        };

        match self.webhook.deliver_once(event).await {
            Ok(()) => match self
                .metadata
                .mark_webhook_delivered(&entry.id, lease_token)
                .await
            {
                Ok(true) => {
                    self.metrics.record_webhook_outbox("delivered");
                    debug!(
                        outbox_id = %entry.id,
                        video_id = %entry.video_id,
                        event_type = %entry.event_type,
                        "delivered webhook outbox event"
                    );
                    true
                }
                Ok(false) => {
                    warn!(
                        outbox_id = %entry.id,
                        video_id = %entry.video_id,
                        "webhook outbox lease lost before marking delivered"
                    );
                    false
                }
                Err(err) => {
                    warn!(
                        outbox_id = %entry.id,
                        video_id = %entry.video_id,
                        error = %err,
                        "failed to mark webhook outbox row delivered"
                    );
                    false
                }
            },
            Err(err) => {
                let next_attempts = entry.attempts.saturating_add(1);
                let max_attempts = entry.max_attempts.max(1);
                let dead_letter = next_attempts >= max_attempts;
                let shift = entry.attempts.min(10);
                let backoff_secs = self
                    .base_backoff_secs
                    .saturating_mul(1u64 << shift)
                    .min(MAX_OUTBOX_BACKOFF_SECS);
                let next_attempt_at = Utc::now()
                    + chrono::Duration::seconds(i64::try_from(backoff_secs).unwrap_or(900));
                let err_msg = err.to_string();

                match self
                    .metadata
                    .reschedule_webhook_outbox(
                        &entry.id,
                        lease_token,
                        next_attempts,
                        next_attempt_at,
                        &err_msg,
                        dead_letter,
                    )
                    .await
                {
                    Ok(true) if dead_letter => {
                        self.metrics.record_webhook_outbox("dead_letter");
                        warn!(
                            outbox_id = %entry.id,
                            video_id = %entry.video_id,
                            attempts = next_attempts,
                            error = %err_msg,
                            "webhook outbox entry moved to dead_letter"
                        );
                    }
                    Ok(true) => {
                        self.metrics.record_webhook_outbox("rescheduled");
                    }
                    Ok(false) => {
                        warn!(
                            outbox_id = %entry.id,
                            video_id = %entry.video_id,
                            "webhook outbox lease lost before rescheduling"
                        );
                    }
                    Err(update_err) => {
                        warn!(
                            outbox_id = %entry.id,
                            video_id = %entry.video_id,
                            error = %update_err,
                            "failed to reschedule failed webhook outbox row"
                        );
                    }
                }
                false
            }
        }
    }
}
