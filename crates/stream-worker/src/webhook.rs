//! HTTP webhook delivery with HMAC-SHA256 payload signing and bounded exponential backoff.

use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::header::CONTENT_TYPE;
use reqwest::{Client, StatusCode};
use sha2::Sha256;
use stream_core::{CoreError, CoreResult, WebhookConfig, WebhookEvent, WebhookNotifier};
use tracing::{debug, warn};

const DEFAULT_BASE_DELAY_MS: u64 = 1_000;
const SIGNATURE_HEADER: &str = "X-Stream-Signature";
const TIMESTAMP_HEADER: &str = "X-Stream-Timestamp";

type HmacSha256 = Hmac<Sha256>;

/// HTTP implementation of [`WebhookNotifier`] supporting HMAC-SHA256 signing and bounded retries.
#[derive(Debug, Clone)]
pub struct HttpWebhookNotifier {
    cfg: WebhookConfig,
    client: Client,
    base_delay_ms: u64,
}

impl HttpWebhookNotifier {
    /// Creates a new [`HttpWebhookNotifier`] using default exponential backoff (`1s`, `3s`, `9s`, ...).
    pub fn new(cfg: WebhookConfig) -> Self {
        Self::with_backoff(cfg, DEFAULT_BASE_DELAY_MS)
    }

    /// Creates a new [`HttpWebhookNotifier`] with a custom base backoff delay in milliseconds.
    pub fn with_backoff(cfg: WebhookConfig, base_delay_ms: u64) -> Self {
        let timeout = Duration::from_secs(cfg.timeout_secs.max(1));
        let client = Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_else(|_| Client::new());

        Self {
            cfg,
            client,
            base_delay_ms,
        }
    }

    /// Computes `"sha256=<lowercase_hex>"` HMAC-SHA256 signature for `body` using `secret`.
    pub fn sign_payload(secret: &str, body: &[u8]) -> String {
        let mut mac =
            HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
        mac.update(body);
        let digest = mac.finalize().into_bytes();
        format!("sha256={}", hex::encode(digest))
    }

    fn backoff_delay(&self, attempt_idx: u32) -> Duration {
        let factor = 3u64.saturating_pow(attempt_idx.min(10));
        Duration::from_millis(self.base_delay_ms.saturating_mul(factor))
    }
}

fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
}

#[async_trait]
impl WebhookNotifier for HttpWebhookNotifier {
    async fn notify(&self, event: WebhookEvent) -> CoreResult<()> {
        let Some(url) = event
            .override_url
            .as_deref()
            .or(self.cfg.url.as_deref())
            .map(str::trim)
            .filter(|u| !u.is_empty())
        else {
            debug!(video_id = %event.video_id, "webhook url not configured; skipping delivery");
            return Ok(());
        };

        let body = serde_json::to_vec(&event).map_err(|err| {
            CoreError::External(format!("failed to serialize webhook event: {err}"))
        })?;

        let signature = self
            .cfg
            .secret
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|secret| Self::sign_payload(secret, &body));

        let max_attempts = self.cfg.max_retries.max(1);
        let mut last_error = String::new();
        let timestamp = Utc::now().timestamp().to_string();

        for attempt_idx in 0..max_attempts {
            let mut req = self
                .client
                .post(url)
                .header(CONTENT_TYPE, "application/json")
                .header(TIMESTAMP_HEADER, &timestamp)
                .body(body.clone());

            if let Some(sig) = &signature {
                req = req.header(SIGNATURE_HEADER, sig);
            }

            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        debug!(
                            video_id = %event.video_id,
                            attempt = attempt_idx + 1,
                            status = %status,
                            "webhook delivered"
                        );
                        return Ok(());
                    }

                    if !is_retryable_status(status) {
                        return Err(CoreError::External(format!(
                            "webhook delivery rejected with status {status}"
                        )));
                    }

                    last_error = format!("webhook returned retryable status {status}");
                    warn!(
                        video_id = %event.video_id,
                        attempt = attempt_idx + 1,
                        max_attempts,
                        status = %status,
                        "webhook delivery failed with retryable status"
                    );
                }
                Err(err) => {
                    last_error = format!("webhook request error: {err}");
                    warn!(
                        video_id = %event.video_id,
                        attempt = attempt_idx + 1,
                        max_attempts,
                        error = %err,
                        "webhook delivery request failed"
                    );
                }
            }

            if attempt_idx + 1 < max_attempts {
                let delay = self.backoff_delay(attempt_idx);
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
            }
        }

        Err(CoreError::External(format!(
            "webhook delivery failed after {max_attempts} attempt(s): {last_error}"
        )))
    }
}
