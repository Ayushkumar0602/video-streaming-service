//! Pluggable compute execution backends ([`ComputeExecutor`]) and AES-128 key provisioning
//! ([`EncryptionKeyProvider`]).

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::header::CONTENT_TYPE;
use sha2::Sha256;
use stream_core::{
    validate_webhook_target_url, AppConfig, ComputeDispatchReceipt, ComputeDispatchRequest,
    ComputeExecutor, CoreError, CoreResult, EncryptionKeyProvider, MediaEncryptionKey,
    MIN_HMAC_SECRET_BYTES,
};
use zeroize::Zeroize;

use crate::webhook::{
    HttpWebhookNotifier, SsrfSafeDnsResolver, SIGNATURE_HEADER, TIMESTAMP_HEADER,
};

type HmacSha256 = Hmac<Sha256>;

fn build_compute_http_client(allow_private_endpoints: bool) -> CoreResult<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none());
    if !allow_private_endpoints {
        builder = builder.dns_resolver(Arc::new(SsrfSafeDnsResolver));
    }
    builder
        .build()
        .map_err(|err| CoreError::External(format!("failed building http client: {err}")))
}

/// In-process embedded worker dispatch executor (default single-node / DaemonSet mode).
#[derive(Debug, Clone, Copy, Default)]
pub struct EmbeddedWorkerExecutor;

#[async_trait]
impl ComputeExecutor for EmbeddedWorkerExecutor {
    fn executor_name(&self) -> &'static str {
        "embedded"
    }

    async fn dispatch_job(
        &self,
        req: ComputeDispatchRequest,
    ) -> CoreResult<ComputeDispatchReceipt> {
        Ok(ComputeDispatchReceipt {
            executor: self.executor_name().to_string(),
            execution_ref: req.job_id,
        })
    }
}

/// Dispatches each job as a one-shot Kubernetes `batch/v1` `Job` running
/// `stream-server --mode worker-once --job-id <job_id>` (EKS / K8s attachment).
#[derive(Clone)]
pub struct KubernetesJobExecutor {
    api_server_url: String,
    namespace: String,
    image: String,
    bearer_token: Option<String>,
    service_account: Option<String>,
    http: reqwest::Client,
}

impl fmt::Debug for KubernetesJobExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KubernetesJobExecutor")
            .field("api_server_url", &self.api_server_url)
            .field("namespace", &self.namespace)
            .field("image", &self.image)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

impl KubernetesJobExecutor {
    pub fn new(
        api_server_url: impl Into<String>,
        namespace: impl Into<String>,
        image: impl Into<String>,
        bearer_token: Option<String>,
        service_account: Option<String>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let api_server_url = api_server_url
            .into()
            .trim()
            .trim_end_matches('/')
            .to_string();
        let namespace = namespace.into().trim().to_string();
        let image = image.into().trim().to_string();
        if api_server_url.is_empty() || namespace.is_empty() || image.is_empty() {
            return Err(CoreError::Validation(
                "KubernetesJobExecutor requires non-empty api_server_url, namespace, and image"
                    .into(),
            ));
        }
        validate_webhook_target_url(
            "kubernetes.api_server_url",
            &api_server_url,
            allow_private_endpoints,
        )?;
        Ok(Self {
            api_server_url,
            namespace,
            image,
            bearer_token,
            service_account,
            http: build_compute_http_client(allow_private_endpoints)?,
        })
    }
}

#[async_trait]
impl ComputeExecutor for KubernetesJobExecutor {
    fn executor_name(&self) -> &'static str {
        "eks"
    }

    async fn dispatch_job(
        &self,
        req: ComputeDispatchRequest,
    ) -> CoreResult<ComputeDispatchReceipt> {
        let safe_job: String = req
            .job_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
            .take(40)
            .collect::<String>()
            .to_ascii_lowercase();
        let job_name = format!("stream-worker-{safe_job}");
        let url = format!(
            "{}/apis/batch/v1/namespaces/{}/jobs",
            self.api_server_url, self.namespace
        );
        let mut env_vars = vec![
            serde_json::json!({ "name": "STREAM_VIDEO_ID", "value": req.video_id }),
            serde_json::json!({ "name": "STREAM_STORAGE_LOCATION", "value": req.storage_location }),
        ];
        if let Some(ref tid) = req.tenant_id {
            env_vars.push(serde_json::json!({ "name": "STREAM_TENANT_ID", "value": tid }));
        }
        let mut pod_spec = serde_json::json!({
            "restartPolicy": "Never",
            "containers": [{
                "name": "worker",
                "image": self.image,
                "args": ["--mode", "worker-once", "--job-id", req.job_id],
                "env": env_vars
            }]
        });
        if let Some(ref sa) = self.service_account {
            pod_spec["serviceAccountName"] = serde_json::Value::String(sa.clone());
        }
        let body = serde_json::json!({
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": job_name,
                "labels": {
                    "app": "stream-server",
                    "streamstudio.io/job-id": req.job_id,
                    "streamstudio.io/video-id": req.video_id,
                }
            },
            "spec": {
                "backoffLimit": 1,
                "ttlSecondsAfterFinished": 3600,
                "template": {
                    "spec": pod_spec
                }
            }
        });
        let mut builder = self.http.post(&url).json(&body);
        if let Some(ref tok) = self.bearer_token {
            builder = builder.bearer_auth(tok);
        }
        let resp = builder
            .send()
            .await
            .map_err(|err| CoreError::External(format!("Kubernetes Job dispatch failed: {err}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(CoreError::External(format!(
                "Kubernetes API rejected Job '{job_name}' ({status}): {txt}"
            )));
        }
        Ok(ComputeDispatchReceipt {
            executor: self.executor_name().to_string(),
            execution_ref: format!("{}/{job_name}", self.namespace),
        })
    }
}

/// Dispatches each job to an AWS ECS `RunTask` HTTP endpoint / bridge (ECS Fargate or EC2 capacity).
#[derive(Clone, Debug)]
pub struct EcsTaskExecutor {
    endpoint_url: String,
    cluster: String,
    task_definition: String,
    container_name: String,
    http: reqwest::Client,
}

impl EcsTaskExecutor {
    pub fn new(
        endpoint_url: impl Into<String>,
        cluster: impl Into<String>,
        task_definition: impl Into<String>,
        container_name: impl Into<String>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let endpoint_url = endpoint_url.into().trim().to_string();
        let cluster = cluster.into().trim().to_string();
        let task_definition = task_definition.into().trim().to_string();
        let container_name = container_name.into().trim().to_string();
        if endpoint_url.is_empty() || cluster.is_empty() || task_definition.is_empty() {
            return Err(CoreError::Validation(
                "EcsTaskExecutor requires endpoint_url, cluster, and task_definition".into(),
            ));
        }
        validate_webhook_target_url("ecs.endpoint_url", &endpoint_url, allow_private_endpoints)?;
        Ok(Self {
            endpoint_url,
            cluster,
            task_definition,
            container_name,
            http: build_compute_http_client(allow_private_endpoints)?,
        })
    }
}

#[async_trait]
impl ComputeExecutor for EcsTaskExecutor {
    fn executor_name(&self) -> &'static str {
        "ecs"
    }

    async fn dispatch_job(
        &self,
        req: ComputeDispatchRequest,
    ) -> CoreResult<ComputeDispatchReceipt> {
        let mut env_vars = vec![
            serde_json::json!({ "name": "STREAM_VIDEO_ID", "value": req.video_id }),
            serde_json::json!({ "name": "STREAM_STORAGE_LOCATION", "value": req.storage_location }),
        ];
        if let Some(ref tid) = req.tenant_id {
            env_vars.push(serde_json::json!({ "name": "STREAM_TENANT_ID", "value": tid }));
        }
        let body = serde_json::json!({
            "cluster": self.cluster,
            "taskDefinition": self.task_definition,
            "launchType": "FARGATE",
            "overrides": {
                "containerOverrides": [{
                    "name": self.container_name,
                    "command": ["--mode", "worker-once", "--job-id", req.job_id],
                    "environment": env_vars
                }]
            }
        });
        let resp = self
            .http
            .post(&self.endpoint_url)
            .header("x-amz-target", "AmazonECSV20141113.RunTask")
            .json(&body)
            .send()
            .await
            .map_err(|err| CoreError::External(format!("ECS RunTask dispatch failed: {err}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(CoreError::External(format!(
                "ECS RunTask rejected ({status}): {txt}"
            )));
        }
        let val: serde_json::Value = resp.json().await.unwrap_or_default();
        let task_arn = val
            .pointer("/tasks/0/taskArn")
            .and_then(|v| v.as_str())
            .unwrap_or("dispatched")
            .to_string();
        Ok(ComputeDispatchReceipt {
            executor: self.executor_name().to_string(),
            execution_ref: task_arn,
        })
    }
}

/// Dispatches job requests to an external HTTP webhook / serverless orchestrator (Lambda / Batch / Custom).
#[derive(Clone)]
pub struct ExternalWebhookExecutor {
    endpoint_url: String,
    bearer_token: Option<String>,
    hmac_secret: Option<String>,
    http: reqwest::Client,
}

impl fmt::Debug for ExternalWebhookExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalWebhookExecutor")
            .field("endpoint_url", &self.endpoint_url)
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
        Ok(Self {
            endpoint_url,
            bearer_token,
            hmac_secret: None,
            http: build_compute_http_client(allow_private_endpoints)?,
        })
    }

    /// Configures an optional HMAC-SHA256 signing secret (`X-Stream-Signature` / `X-Stream-Timestamp`).
    pub fn with_hmac_secret(mut self, secret: Option<String>) -> Self {
        self.hmac_secret = secret
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self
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
        let body = serde_json::to_vec(&req).map_err(|err| {
            CoreError::External(format!(
                "failed to serialize compute dispatch request: {err}"
            ))
        })?;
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

/// Returns `true` when `mode` enables HLS AES-128 encryption (`"aes-128"` or `"aes128"`).
pub fn is_aes128_encryption_mode(mode: &str) -> bool {
    matches!(
        mode.trim().to_ascii_lowercase().as_str(),
        "aes-128" | "aes128"
    )
}

/// Resolves the deterministic AES-128 content key derivation secret shared by `stream-worker` and `stream-api`.
///
/// Checks `master_key_override` (if provided) or `STREAM_MASTER_KEY` first, then explicit
/// `[auth].jwt_hs256_secret`. Never falls back to `[security].admin_bootstrap_token`, which can
/// be generated ephemerally per process and diverge between API and worker pods.
pub fn resolve_aes128_derivation_secret(
    cfg: &AppConfig,
    master_key_override: Option<&str>,
) -> Option<String> {
    let env_master;
    let master = match master_key_override {
        Some(val) => Some(val),
        None => {
            env_master = std::env::var("STREAM_MASTER_KEY").ok();
            env_master.as_deref()
        }
    };
    if let Some(trimmed) = master
        .map(str::trim)
        .filter(|s| s.len() >= MIN_HMAC_SECRET_BYTES)
    {
        return Some(trimmed.to_string());
    }
    cfg.auth
        .jwt_hs256_secret
        .as_deref()
        .map(str::trim)
        .filter(|s| s.len() >= MIN_HMAC_SECRET_BYTES)
        .map(ToOwned::to_owned)
}

/// Deterministic HMAC-SHA256 [`EncryptionKeyProvider`] issuing 128-bit HLS AES-128 keys
/// derived from the cluster master secret so `stream-worker` and `stream-api` agree without
/// storing plaintext keys in the database or CDN manifests.
#[derive(Clone)]
pub struct StaticAes128KeyProvider {
    master_secret: Vec<u8>,
}

impl Drop for StaticAes128KeyProvider {
    fn drop(&mut self) {
        self.master_secret.zeroize();
    }
}

impl fmt::Debug for StaticAes128KeyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticAes128KeyProvider")
            .field("master_secret", &"[redacted]")
            .finish()
    }
}

impl StaticAes128KeyProvider {
    pub fn new(master_secret: impl AsRef<[u8]>) -> CoreResult<Self> {
        let bytes = master_secret.as_ref();
        if bytes.len() < MIN_HMAC_SECRET_BYTES {
            return Err(CoreError::Validation(format!(
                "AES-128 master key derivation secret must be at least {MIN_HMAC_SECRET_BYTES} bytes"
            )));
        }
        Ok(Self {
            master_secret: bytes.to_vec(),
        })
    }

    /// Derives the raw 16-byte AES-128 content key for `video_id` (`GET /streams/{id}/encryption.key`).
    pub fn derive_raw_key(&self, video_id: &str) -> [u8; 16] {
        let mut mac =
            HmacSha256::new_from_slice(&self.master_secret).expect("HMAC accepts keys of any size");
        mac.update(format!("stream-aes128-key:{video_id}").as_bytes());
        let digest = mac.finalize().into_bytes();
        let mut out = [0u8; 16];
        out.copy_from_slice(&digest[..16]);
        out
    }

    /// Derives the deterministic 16-byte IV for `video_id`.
    pub fn derive_iv(&self, video_id: &str) -> [u8; 16] {
        let mut mac =
            HmacSha256::new_from_slice(&self.master_secret).expect("HMAC accepts keys of any size");
        mac.update(format!("stream-aes128-iv:{video_id}").as_bytes());
        let digest = mac.finalize().into_bytes();
        let mut out = [0u8; 16];
        out.copy_from_slice(&digest[..16]);
        out
    }
}

#[async_trait]
impl EncryptionKeyProvider for StaticAes128KeyProvider {
    async fn issue_key(
        &self,
        video_id: &str,
        mode: &str,
    ) -> CoreResult<Option<MediaEncryptionKey>> {
        if !is_aes128_encryption_mode(mode) {
            return Ok(None);
        }
        let raw_key = self.derive_raw_key(video_id);
        let iv = self.derive_iv(video_id);
        Ok(Some(MediaEncryptionKey {
            scheme: "aes-128".to_string(),
            key_id: format!("k-{video_id}"),
            key_hex: hex::encode(raw_key),
            iv_hex: Some(hex::encode(iv)),
            key_uri: format!("/streams/{video_id}/encryption.key"),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn aes128_key_provider_derives_consistent_16_byte_keys_and_skips_none() {
        let provider = StaticAes128KeyProvider::new(b"0123456789abcdef0123456789abcdef").unwrap();
        assert!(provider.issue_key("vid_1", "none").await.unwrap().is_none());

        let k1 = provider
            .issue_key("vid_1", "aes-128")
            .await
            .unwrap()
            .unwrap();
        let k2 = provider
            .issue_key("vid_1", "aes-128")
            .await
            .unwrap()
            .unwrap();
        let k3 = provider
            .issue_key("vid_2", "aes-128")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(k1.key_hex, k2.key_hex);
        assert_ne!(k1.key_hex, k3.key_hex);
        assert_eq!(k1.key_hex.len(), 32);
        assert_eq!(k1.key_uri, "/streams/vid_1/encryption.key");
        assert!(!format!("{k1:?}").contains(&k1.key_hex));

        // Manifest schema uses "aes128"; both spellings must derive the identical key.
        let k_manifest = provider
            .issue_key("vid_1", "aes128")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(k_manifest.key_hex, k1.key_hex);
        assert_eq!(k_manifest.iv_hex, k1.iv_hex);
        assert_eq!(k_manifest.scheme, "aes-128");
    }

    #[test]
    fn resolve_aes128_secret_prefers_master_key_then_jwt_and_never_uses_bootstrap_token() {
        let mut cfg = AppConfig::default();
        cfg.security.admin_bootstrap_token =
            Some("bootstrap-token-must-never-be-used-for-aes128".into());
        assert_eq!(resolve_aes128_derivation_secret(&cfg, Some("")), None);

        cfg.auth.jwt_hs256_secret = Some("shared-jwt-secret-at-least-32-bytes!".into());
        assert_eq!(
            resolve_aes128_derivation_secret(&cfg, Some("")).as_deref(),
            Some("shared-jwt-secret-at-least-32-bytes!")
        );

        assert_eq!(
            resolve_aes128_derivation_secret(&cfg, Some("explicit-master-key-at-least-32-bytes!"))
                .as_deref(),
            Some("explicit-master-key-at-least-32-bytes!")
        );
    }

    #[tokio::test]
    async fn embedded_executor_dispatches_cleanly() {
        let exec = EmbeddedWorkerExecutor;
        let receipt = exec
            .dispatch_job(ComputeDispatchRequest {
                job_id: "job_42".into(),
                video_id: "vid_42".into(),
                storage_location: "r2".into(),
                tenant_id: None,
            })
            .await
            .unwrap();
        assert_eq!(receipt.executor, "embedded");
        assert_eq!(receipt.execution_ref, "job_42");
    }
}
