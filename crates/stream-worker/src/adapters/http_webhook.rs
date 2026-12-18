//! Universal HTTP webhook / serverless compute adapter (AWS Lambda, Cloud Run, Azure Functions, Nomad, VM).

use std::fmt;

use async_trait::async_trait;
use chrono::Utc;
use reqwest::header::CONTENT_TYPE;
use stream_core::{
    mint_job_token, validate_webhook_target_url, ComputeDispatchReceipt, ComputeDispatchRequest,
    ComputeExecutor, CoreError, CoreResult, SignedExecutionEnvelope, SignedJobClaims,
};

use super::build_compute_http_client_with_timeout;
use crate::webhook::{HttpWebhookNotifier, SIGNATURE_HEADER, TIMESTAMP_HEADER};

pub(crate) const DEFAULT_WEBHOOK_DISPATCH_TIMEOUT_SECS: u64 = 120;

pub(crate) fn configured_webhook_timeout_secs() -> u64 {
    std::env::var("STREAM_DISPATCH_WEBHOOK_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_WEBHOOK_DISPATCH_TIMEOUT_SECS)
        .min(900)
}

/// Dispatches job requests to an external HTTP webhook / serverless orchestrator
/// (`db_poll` payload or stateless `signed_stateless` envelope with scoped `job_token`).
#[derive(Clone)]
pub struct ExternalWebhookExecutor {
    endpoint_url: String,
    bearer_token: Option<String>,
    hmac_secret: Option<String>,
    envelope_mode: String,
    control_plane_base_url: Option<String>,
    job_token_secret: Option<String>,
    job_token_ttl_secs: i64,
    http: reqwest::Client,
}

impl fmt::Debug for ExternalWebhookExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalWebhookExecutor")
            .field("endpoint_url", &self.endpoint_url)
            .field("envelope_mode", &self.envelope_mode)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "hmac_secret",
                &self.hmac_secret.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

impl ExternalWebhookExecutor {
    pub fn new(
        endpoint_url: impl Into<String>,
        bearer_token: Option<String>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let endpoint_url = endpoint_url.into().trim().to_string();
        validate_webhook_target_url(
            "compute.webhook_url",
            &endpoint_url,
            allow_private_endpoints,
        )?;
        let timeout_secs = configured_webhook_timeout_secs();
        Ok(Self {
            endpoint_url,
            bearer_token,
            hmac_secret: None,
            envelope_mode: "db_poll".to_string(),
            control_plane_base_url: None,
            job_token_secret: None,
            job_token_ttl_secs: 7200,
            http: build_compute_http_client_with_timeout(
                allow_private_endpoints,
                None,
                timeout_secs,
            )?,
        })
    }

    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    /// Configures an optional HMAC-SHA256 signing secret (`X-Stream-Signature` / `X-Stream-Timestamp`).
    pub fn with_hmac_secret(mut self, secret: Option<String>) -> Self {
        self.hmac_secret = secret
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self
    }

    /// Enables stateless signed execution envelopes (`"signed_stateless"`) for DB-less serverless workers.
    pub fn with_signed_envelope_config(
        mut self,
        envelope_mode: Option<String>,
        control_plane_base_url: Option<String>,
        job_token_secret: Option<String>,
    ) -> Self {
        if let Some(mode) = envelope_mode.map(|s| s.trim().to_ascii_lowercase()) {
            if !mode.is_empty() {
                self.envelope_mode = mode;
            }
        }
        self.control_plane_base_url = control_plane_base_url
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty());
        self.job_token_secret = job_token_secret
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self
    }

    fn serialize_payload(&self, req: &ComputeDispatchRequest) -> CoreResult<Vec<u8>> {
        if matches!(
            self.envelope_mode.as_str(),
            "signed_stateless" | "signed_job_token"
        ) {
            let secret = self.job_token_secret.as_deref().ok_or_else(|| {
                CoreError::Validation(
                    "signed_stateless worker envelope requires >=32-byte STREAM_DISPATCH_WEBHOOK_SECRET or STREAM_WORKER_CONTROL_TOKEN"
                        .into(),
                )
            })?;
            let exp_unix = Utc::now().timestamp() + self.job_token_ttl_secs.max(60);
            let job_token = mint_job_token(
                secret,
                &SignedJobClaims {
                    job_id: req.job_id.clone(),
                    video_id: req.video_id.clone(),
                    tenant_id: req.tenant_id.clone(),
                    exp_unix,
                    worker_id: None,
                    attempt: None,
                    dispatch_generation: req.dispatch_generation,
                },
            )?;
            let progress_callback_url = self
                .control_plane_base_url
                .as_ref()
                .map(|b| format!("{b}/v1/internal/workers/jobs/{}/progress", req.job_id));
            let completion_callback_url = self
                .control_plane_base_url
                .as_ref()
                .map(|b| format!("{b}/v1/internal/workers/jobs/{}/complete", req.job_id));

            let envelope = SignedExecutionEnvelope {
                dispatch: req.clone(),
                envelope_mode: "signed_stateless".to_string(),
                job_token: Some(job_token),
                progress_callback_url,
                completion_callback_url,
            };
            serde_json::to_vec(&envelope).map_err(|err| {
                CoreError::External(format!("failed to serialize signed worker envelope: {err}"))
            })
        } else {
            serde_json::to_vec(req).map_err(|err| {
                CoreError::External(format!(
                    "failed to serialize compute dispatch request: {err}"
                ))
            })
        }
    }
}

#[async_trait]
impl ComputeExecutor for ExternalWebhookExecutor {
    fn executor_name(&self) -> &'static str {
        "external_webhook"
    }

    async fn dispatch_job(
        &self,
        req: ComputeDispatchRequest,
    ) -> CoreResult<ComputeDispatchReceipt> {
        let body = self.serialize_payload(&req)?;
        let timestamp = Utc::now().timestamp().to_string();
        let signature = self
            .hmac_secret
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|secret| {
                HttpWebhookNotifier::sign_payload_with_timestamp(secret, &timestamp, &body)
            });

        let mut builder = self
            .http
            .post(&self.endpoint_url)
            .header(CONTENT_TYPE, "application/json")
            .header(TIMESTAMP_HEADER, &timestamp)
            .body(body);
        if let Some(ref sig) = signature {
            builder = builder.header(SIGNATURE_HEADER, sig);
        }
        if let Some(ref tok) = self.bearer_token {
            builder = builder.bearer_auth(tok);
        }
        let resp = builder.send().await.map_err(|err| {
            CoreError::External(format!("external compute dispatch failed: {err}"))
        })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(CoreError::External(format!(
                "external compute webhook returned {status}: {txt}"
            )));
        }
        let val: serde_json::Value = resp.json().await.unwrap_or_default();
        let ref_id = val
            .get("execution_ref")
            .and_then(|v| v.as_str())
            .unwrap_or(&req.job_id)
            .to_string();
        Ok(ComputeDispatchReceipt {
            executor: self.executor_name().to_string(),
            execution_ref: ref_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::test_support::spawn_mock_http_server;
    use stream_core::verify_job_token;

    #[tokio::test]
    async fn http_webhook_signed_stateless_sends_valid_job_token_envelope() {
        let (url, rx) =
            spawn_mock_http_server("200 OK", r#"{"execution_ref":"lambda-req-99"}"#).await;
        let exec = ExternalWebhookExecutor::new(format!("{url}/invoke"), None, true)
            .unwrap()
            .with_hmac_secret(Some("0123456789abcdef0123456789abcdef".into()))
            .with_signed_envelope_config(
                Some("signed_stateless".into()),
                Some("https://cp.example.com".into()),
                Some("master-secret-0123456789abcdef01".into()),
            );

        let receipt = exec
            .dispatch_job(ComputeDispatchRequest {
                job_id: "job_fn_1".into(),
                video_id: "vid_fn_1".into(),
                storage_location: "r2".into(),
                tenant_id: Some("t1".into()),
                attempt: None,
                dispatch_generation: None,
            })
            .await
            .unwrap();
        assert_eq!(receipt.execution_ref, "lambda-req-99");

        let captured = rx.await.unwrap();
        let env: SignedExecutionEnvelope = serde_json::from_str(&captured.body).unwrap();
        assert_eq!(env.envelope_mode, "signed_stateless");
        assert_eq!(
            env.progress_callback_url.as_deref(),
            Some("https://cp.example.com/v1/internal/workers/jobs/job_fn_1/progress")
        );
        let tok = env.job_token.as_deref().unwrap();
        let claims = verify_job_token(
            "master-secret-0123456789abcdef01",
            tok,
            "job_fn_1",
            Utc::now().timestamp(),
        )
        .unwrap();
        assert_eq!(claims.video_id, "vid_fn_1");
    }
}
