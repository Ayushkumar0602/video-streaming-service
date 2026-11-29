//! HTTP webhook delivery with HMAC-SHA256 payload signing, SSRF protection, and bounded exponential backoff.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::CONTENT_TYPE;
use reqwest::{redirect, Client, StatusCode};
use sha2::Sha256;
use stream_core::{
    is_forbidden_ssrf_ip, validate_webhook_target_url, CoreError, CoreResult, WebhookConfig,
    WebhookEvent, WebhookNotifier,
};
use tracing::{debug, warn};

const DEFAULT_BASE_DELAY_MS: u64 = 1_000;
const MAX_OUTBOX_ATTEMPT_TIMEOUT_SECS: u64 = 30;
const SIGNATURE_HEADER: &str = "X-Stream-Signature";
const TIMESTAMP_HEADER: &str = "X-Stream-Timestamp";

type HmacSha256 = Hmac<Sha256>;

/// DNS resolver that rejects private, loopback, link-local, and metadata IPs at connect time.
#[derive(Debug)]
struct SsrfSafeDnsResolver;

impl Resolve for SsrfSafeDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|err| -> Box<dyn std::error::Error + Send + Sync> { Box::new(err) })?
                .collect();
            if addrs.is_empty() {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("DNS resolution returned no addresses for '{host}'"),
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }
            for addr in &addrs {
                if is_forbidden_ssrf_ip(addr.ip()) {
                    return Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!(
                            "webhook target '{host}' resolved to disallowed IP {}",
                            addr.ip()
                        ),
                    ))
                        as Box<dyn std::error::Error + Send + Sync>);
                }
            }
            let iter: Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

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
        let mut builder = Client::builder()
            .timeout(timeout)
            .redirect(redirect::Policy::none());
        if !cfg.allow_private_urls {
            builder = builder.dns_resolver(Arc::new(SsrfSafeDnsResolver));
        }
        let client = builder.build().unwrap_or_else(|_| Client::new());

        Self {
            cfg,
            client,
            base_delay_ms,
        }
    }

    /// Computes `"sha256=<lowercase_hex>"` HMAC-SHA256 signature over raw `body` using `secret`.
    pub fn sign_payload(secret: &str, body: &[u8]) -> String {
        let mut mac =
            HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
        mac.update(body);
        let digest = mac.finalize().into_bytes();
        format!("sha256={}", hex::encode(digest))
    }

    /// Computes `"sha256=<lowercase_hex>"` HMAC-SHA256 signature over `"{timestamp}.{body}"`.
    pub fn sign_payload_with_timestamp(secret: &str, timestamp: &str, body: &[u8]) -> String {
        let mut mac =
            HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
        mac.update(timestamp.as_bytes());
        mac.update(b".");
        mac.update(body);
        let digest = mac.finalize().into_bytes();
        format!("sha256={}", hex::encode(digest))
    }

    fn backoff_delay(&self, attempt_idx: u32) -> Duration {
        let factor = 3u64.saturating_pow(attempt_idx.min(10));
        Duration::from_millis(self.base_delay_ms.saturating_mul(factor))
    }

    fn resolve_target_and_body(
        &self,
        event: &WebhookEvent,
    ) -> CoreResult<Option<(String, Vec<u8>)>> {
        let Some(url) = event
            .override_url
            .as_deref()
            .or(self.cfg.url.as_deref())
            .map(str::trim)
            .filter(|u| !u.is_empty())
        else {
            debug!(video_id = %event.video_id, "webhook url not configured; skipping delivery");
            return Ok(None);
        };

        validate_webhook_target_url("webhook_url", url, self.cfg.allow_private_urls)?;
        let body = serde_json::to_vec(event).map_err(|err| {
            CoreError::External(format!("failed to serialize webhook event: {err}"))
        })?;
        Ok(Some((url.to_string(), body)))
    }

    async fn send_single_attempt(
        &self,
        url: &str,
        video_id: &str,
        body: &[u8],
        attempt: u32,
        max_attempts: u32,
        timeout: Duration,
    ) -> Result<(), (bool, CoreError)> {
        let timestamp = Utc::now().timestamp().to_string();
        let signature = self
            .cfg
            .secret
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|secret| Self::sign_payload_with_timestamp(secret, &timestamp, body));

        let mut req = self
            .client
            .post(url)
            .timeout(timeout)
            .header(CONTENT_TYPE, "application/json")
            .header(TIMESTAMP_HEADER, &timestamp)
            .body(body.to_vec());

        if let Some(sig) = &signature {
            req = req.header(SIGNATURE_HEADER, sig);
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    debug!(
                        video_id = %video_id,
                        attempt,
                        status = %status,
                        "webhook delivered"
                    );
                    Ok(())
                } else if is_retryable_status(status) {
                    warn!(
                        video_id = %video_id,
                        attempt,
                        max_attempts,
                        status = %status,
                        "webhook delivery failed with retryable status"
                    );
                    Err((
                        true,
                        CoreError::External(format!("webhook returned retryable status {status}")),
                    ))
                } else {
                    Err((
                        false,
                        CoreError::External(format!(
                            "webhook delivery rejected with status {status}"
                        )),
                    ))
                }
            }
            Err(err) => {
                warn!(
                    video_id = %video_id,
                    attempt,
                    max_attempts,
                    error = %err,
                    "webhook delivery request failed"
                );
                Err((
                    true,
                    CoreError::External(format!("webhook request error: {err}")),
                ))
            }
        }
    }
}

fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
}

#[async_trait]
impl WebhookNotifier for HttpWebhookNotifier {
    async fn notify(&self, event: WebhookEvent) -> CoreResult<()> {
        let Some((url, body)) = self.resolve_target_and_body(&event)? else {
            return Ok(());
        };

        let max_attempts = self.cfg.max_retries.max(1);
        let timeout = Duration::from_secs(self.cfg.timeout_secs.max(1));
        let mut last_error = String::new();

        for attempt_idx in 0..max_attempts {
            match self
                .send_single_attempt(
                    &url,
                    &event.video_id,
                    &body,
                    attempt_idx + 1,
                    max_attempts,
                    timeout,
                )
                .await
            {
                Ok(()) => return Ok(()),
                Err((false, err)) => return Err(err),
                Err((true, err)) => {
                    last_error = err.to_string();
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

    async fn deliver_once(&self, event: WebhookEvent) -> CoreResult<()> {
        let Some((url, body)) = self.resolve_target_and_body(&event)? else {
            return Ok(());
        };
        let bounded_timeout = Duration::from_secs(
            self.cfg
                .timeout_secs
                .clamp(1, MAX_OUTBOX_ATTEMPT_TIMEOUT_SECS),
        );
        self.send_single_attempt(&url, &event.video_id, &body, 1, 1, bounded_timeout)
            .await
            .map_err(|(_, err)| err)
    }
}
