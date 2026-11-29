//! Transactional webhook outbox dispatcher for crash-safe webhook delivery and retries.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use stream_core::{CoreResult, MetadataStore, WebhookEvent, WebhookNotifier, WebhookOutboxEntry};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

pub const DEFAULT_OUTBOX_MAX_ATTEMPTS: u32 = 8;
const DEFAULT_OUTBOX_BATCH_LIMIT: u32 = 25;
const DEFAULT_OUTBOX_POLL_INTERVAL_SECS: u64 = 2;
const DEFAULT_OUTBOX_BASE_BACKOFF_SECS: u64 = 5;
const MAX_OUTBOX_BACKOFF_SECS: u64 = 900;

/// Background and on-demand dispatcher delivering persisted [`WebhookOutboxEntry`] rows.
#[derive(Clone)]
pub struct OutboxDispatcher {
    metadata: Arc<dyn MetadataStore>,
    webhook: Arc<dyn WebhookNotifier>,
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
            wake: Arc::new(Notify::new()),
            batch_limit: DEFAULT_OUTBOX_BATCH_LIMIT,
            poll_interval,
            base_backoff_secs,
        }
    }

    /// Wakes the background dispatcher loop immediately after committing a new outbox event.
    pub fn notify_wake(&self) {
        self.wake.notify_one();
    }

    /// Claims and attempts delivery for up to `batch_limit` due outbox entries once.
    pub async fn dispatch_due_once(&self) -> CoreResult<usize> {
        let due = self
            .metadata
            .claim_due_webhook_outbox(Utc::now(), self.batch_limit)
            .await?;

        let mut delivered = 0usize;
        for entry in due {
            if self.deliver_entry(&entry).await {
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Continuously polls and delivers due outbox events until `shutdown` is cancelled.
    pub async fn run_loop(&self, shutdown: CancellationToken) {
        loop {
            if let Err(err) = self.dispatch_due_once().await {
                warn!(error = %err, "webhook outbox dispatch pass failed");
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
        let event = match serde_json::from_str::<WebhookEvent>(&entry.payload_json) {
            Ok(mut ev) => {
                if ev.override_url.is_none() && !entry.target_url.trim().is_empty() {
                    ev.override_url = Some(entry.target_url.clone());
                }
                ev
            }
            Err(err) => {
                let err_msg = format!("corrupt outbox payload JSON: {err}");
                let _ = self
                    .metadata
                    .reschedule_webhook_outbox(
                        &entry.id,
                        entry.attempts.saturating_add(1),
                        Utc::now(),
                        &err_msg,
                        true,
                    )
                    .await;
                return false;
            }
        };

        match self.webhook.notify(event).await {
            Ok(()) => {
                if let Err(err) = self.metadata.mark_webhook_delivered(&entry.id).await {
                    warn!(
                        outbox_id = %entry.id,
                        video_id = %entry.video_id,
                        error = %err,
                        "failed to mark webhook outbox row delivered"
                    );
                    return false;
                }
                debug!(
                    outbox_id = %entry.id,
                    video_id = %entry.video_id,
                    event_type = %entry.event_type,
                    "delivered webhook outbox event"
                );
                true
            }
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

                if let Err(update_err) = self
                    .metadata
                    .reschedule_webhook_outbox(
                        &entry.id,
                        next_attempts,
                        next_attempt_at,
                        &err_msg,
                        dead_letter,
                    )
                    .await
                {
                    warn!(
                        outbox_id = %entry.id,
                        video_id = %entry.video_id,
                        error = %update_err,
                        "failed to reschedule failed webhook outbox row"
                    );
                } else if dead_letter {
                    warn!(
                        outbox_id = %entry.id,
                        video_id = %entry.video_id,
                        attempts = next_attempts,
                        error = %err_msg,
                        "webhook outbox entry moved to dead_letter"
                    );
                }
                false
            }
        }
    }
}
