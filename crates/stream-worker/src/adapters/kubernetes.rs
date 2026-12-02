//! CNCF Kubernetes `batch/v1` Job adapter (works uniformly on EKS, GKE, AKS, k3s, bare-metal K8s).

use std::collections::BTreeMap;
use std::fmt;

use async_trait::async_trait;
use reqwest::StatusCode;
use serde_json::{json, Value};
use stream_core::{
    validate_webhook_target_url, ComputeDispatchReceipt, ComputeDispatchRequest, ComputeExecutor,
    CoreError, CoreResult,
};
use tracing::info;

use super::build_compute_http_client;

/// Pod/Job specification overrides supplied via `ComputeAttachmentSpec` / manifests.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KubernetesJobTemplate {
    pub env_from_secrets: Vec<String>,
    pub env_from_configmaps: Vec<String>,
    pub image_pull_secrets: Vec<String>,
    pub cpu_request: Option<String>,
    pub cpu_limit: Option<String>,
    pub memory_request: Option<String>,
    pub memory_limit: Option<String>,
    pub ephemeral_storage_request: Option<String>,
    pub ephemeral_storage_limit: Option<String>,
    pub scratch_mount_path: Option<String>,
    pub scratch_size_limit: Option<String>,
    pub node_selector: BTreeMap<String, String>,
    pub run_as_non_root: bool,
    pub run_as_user: Option<u64>,
    pub ttl_seconds_after_finished: u32,
    pub ca_cert_pem: Option<String>,
}

/// Dispatches each transcode job as an idempotent Kubernetes `batch/v1` `Job`
/// running `stream-server --mode worker-once --job-id <job_id>`.
#[derive(Clone)]
pub struct KubernetesJobExecutor {
    api_server_url: String,
    namespace: String,
    image: String,
    bearer_token: Option<String>,
    service_account: Option<String>,
    template: KubernetesJobTemplate,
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
        Self::with_template(
            api_server_url,
            namespace,
            image,
            bearer_token,
            service_account,
            KubernetesJobTemplate {
                ttl_seconds_after_finished: 3600,
                ..Default::default()
            },
            allow_private_endpoints,
        )
    }

    /// Creates a `KubernetesJobExecutor` with custom Pod/Secret/Resource template settings.
    pub fn with_template(
        api_server_url: impl Into<String>,
        namespace: impl Into<String>,
        image: impl Into<String>,
        bearer_token: Option<String>,
        service_account: Option<String>,
        template: KubernetesJobTemplate,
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
        let http =
            build_compute_http_client(allow_private_endpoints, template.ca_cert_pem.as_deref())?;
        Ok(Self {
            api_server_url,
            namespace,
            image,
            bearer_token,
            service_account,
            template,
            http,
        })
    }

    /// Builds the `batch/v1` `Job` JSON payload (isolated for deterministic testing).
    pub fn build_job_manifest(&self, req: &ComputeDispatchRequest) -> Value {
        let job_name = k8s_job_name(&req.job_id);
        let mut env_vars = vec![
            json!({ "name": "STREAM_VIDEO_ID", "value": req.video_id }),
            json!({ "name": "STREAM_STORAGE_LOCATION", "value": req.storage_location }),
        ];
        if let Some(ref tid) = req.tenant_id {
            env_vars.push(json!({ "name": "STREAM_TENANT_ID", "value": tid }));
        }

        let mut env_from = Vec::new();
        for s in &self.template.env_from_secrets {
            if !s.trim().is_empty() {
                env_from.push(json!({ "secretRef": { "name": s.trim() } }));
            }
        }
        for cm in &self.template.env_from_configmaps {
            if !cm.trim().is_empty() {
                env_from.push(json!({ "configMapRef": { "name": cm.trim() } }));
            }
        }

        let mut container = json!({
            "name": "worker",
            "image": self.image,
            "args": ["--mode", "worker-once", "--job-id", req.job_id],
            "env": env_vars,
        });
        if !env_from.is_empty() {
            container["envFrom"] = Value::Array(env_from);
        }

        let mut requests = serde_json::Map::new();
        let mut limits = serde_json::Map::new();
        insert_non_empty(&mut requests, "cpu", self.template.cpu_request.as_deref());
        insert_non_empty(&mut limits, "cpu", self.template.cpu_limit.as_deref());
        insert_non_empty(
            &mut requests,
            "memory",
            self.template.memory_request.as_deref(),
        );
        insert_non_empty(&mut limits, "memory", self.template.memory_limit.as_deref());
        insert_non_empty(
            &mut requests,
            "ephemeral-storage",
            self.template.ephemeral_storage_request.as_deref(),
        );
        insert_non_empty(
            &mut limits,
            "ephemeral-storage",
            self.template.ephemeral_storage_limit.as_deref(),
        );
        if !requests.is_empty() || !limits.is_empty() {
            let mut resources = serde_json::Map::new();
            if !requests.is_empty() {
                resources.insert("requests".into(), Value::Object(requests));
            }
            if !limits.is_empty() {
                resources.insert("limits".into(), Value::Object(limits));
            }
            container["resources"] = Value::Object(resources);
        }

        let scratch_mount = self
            .template
            .scratch_mount_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("/tmp/stream-scratch");
        container["volumeMounts"] = json!([{
            "name": "scratch",
            "mountPath": scratch_mount,
        }]);

        let mut empty_dir = serde_json::Map::new();
        if let Some(limit) = self
            .template
            .scratch_size_limit
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            empty_dir.insert("sizeLimit".into(), Value::String(limit.to_string()));
        }

        let mut pod_spec = json!({
            "restartPolicy": "Never",
            "containers": [container],
            "volumes": [{
                "name": "scratch",
                "emptyDir": Value::Object(empty_dir),
            }],
        });
        if let Some(ref sa) = self.service_account {
            pod_spec["serviceAccountName"] = Value::String(sa.clone());
        }
        if !self.template.image_pull_secrets.is_empty() {
            let refs: Vec<Value> = self
                .template
                .image_pull_secrets
                .iter()
                .filter(|s| !s.trim().is_empty())
                .map(|s| json!({ "name": s.trim() }))
                .collect();
            if !refs.is_empty() {
                pod_spec["imagePullSecrets"] = Value::Array(refs);
            }
        }
        if !self.template.node_selector.is_empty() {
            pod_spec["nodeSelector"] =
                serde_json::to_value(&self.template.node_selector).unwrap_or_else(|_| json!({}));
        }
        if self.template.run_as_non_root || self.template.run_as_user.is_some() {
            let mut sc = serde_json::Map::new();
            if self.template.run_as_non_root {
                sc.insert("runAsNonRoot".into(), Value::Bool(true));
            }
            if let Some(uid) = self.template.run_as_user {
                sc.insert("runAsUser".into(), Value::Number(uid.into()));
            }
            pod_spec["securityContext"] = Value::Object(sc);
        }

        let ttl = if self.template.ttl_seconds_after_finished == 0 {
            3600
        } else {
            self.template.ttl_seconds_after_finished
        };

        json!({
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
                "ttlSecondsAfterFinished": ttl,
                "template": {
                    "spec": pod_spec
                }
            }
        })
    }
}

fn k8s_job_name(job_id: &str) -> String {
    let safe_job: String = job_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(40)
        .collect::<String>()
        .to_ascii_lowercase();
    format!("stream-worker-{safe_job}")
}

fn insert_non_empty(map: &mut serde_json::Map<String, Value>, key: &str, val: Option<&str>) {
    if let Some(v) = val.map(str::trim).filter(|s| !s.is_empty()) {
        map.insert(key.to_string(), Value::String(v.to_string()));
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
        let job_name = k8s_job_name(&req.job_id);
        let url = format!(
            "{}/apis/batch/v1/namespaces/{}/jobs",
            self.api_server_url, self.namespace
        );
        let body = self.build_job_manifest(&req);

        let mut builder = self.http.post(&url).json(&body);
        if let Some(ref tok) = self.bearer_token {
            builder = builder.bearer_auth(tok);
        }
        let resp = builder
            .send()
            .await
            .map_err(|err| CoreError::External(format!("Kubernetes Job dispatch failed: {err}")))?;
        let status = resp.status();
        if status == StatusCode::CONFLICT {
            info!(
                job_id = %req.job_id,
                k8s_job = %job_name,
                namespace = %self.namespace,
                "Kubernetes Job already exists (409 Conflict); treating dispatch as idempotent"
            );
            return Ok(ComputeDispatchReceipt {
                executor: self.executor_name().to_string(),
                execution_ref: format!("{}/{job_name}", self.namespace),
            });
        }
        if !status.is_success() {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::test_support::spawn_mock_http_server;

    #[tokio::test]
    async fn k8s_job_manifest_includes_secrets_limits_scratch_and_409_idempotency() {
        let mut node_selector = BTreeMap::new();
        node_selector.insert("workload".into(), "transcode-spot".into());

        let template = KubernetesJobTemplate {
            env_from_secrets: vec!["stream-secrets".into()],
            env_from_configmaps: vec!["stream-config".into()],
            image_pull_secrets: vec!["ghcr-creds".into()],
            cpu_request: Some("500m".into()),
            cpu_limit: Some("2000m".into()),
            memory_request: Some("1Gi".into()),
            memory_limit: Some("4Gi".into()),
            ephemeral_storage_request: Some("10Gi".into()),
            ephemeral_storage_limit: Some("50Gi".into()),
            scratch_mount_path: Some("/var/tmp/scratch".into()),
            scratch_size_limit: Some("40Gi".into()),
            node_selector,
            run_as_non_root: true,
            run_as_user: Some(1000),
            ttl_seconds_after_finished: 1800,
            ca_cert_pem: None,
        };

        let (url, rx) =
            spawn_mock_http_server("409 Conflict", r#"{"reason":"AlreadyExists"}"#).await;
        let exec = KubernetesJobExecutor::with_template(
            url,
            "media-workers",
            "ghcr.io/example/worker:v2",
            Some("k8s-tok".into()),
            Some("worker-sa".into()),
            template,
            true,
        )
        .unwrap();

        let receipt = exec
            .dispatch_job(ComputeDispatchRequest {
                job_id: "Job_ABC-123".into(),
                video_id: "vid_1".into(),
                storage_location: "r2".into(),
                tenant_id: Some("acme".into()),
            })
            .await
            .expect("409 Conflict must be treated as idempotent success");
        assert_eq!(
            receipt.execution_ref,
            "media-workers/stream-worker-jobabc-123"
        );

        let captured = rx.await.unwrap();
        let body: Value = serde_json::from_str(&captured.body).unwrap();
        assert_eq!(
            body.pointer("/spec/ttlSecondsAfterFinished")
                .and_then(Value::as_u64),
            Some(1800)
        );
        assert_eq!(
            body.pointer("/spec/template/spec/containers/0/envFrom/0/secretRef/name")
                .and_then(Value::as_str),
            Some("stream-secrets")
        );
        assert_eq!(
            body.pointer("/spec/template/spec/containers/0/envFrom/1/configMapRef/name")
                .and_then(Value::as_str),
            Some("stream-config")
        );
        assert_eq!(
            body.pointer("/spec/template/spec/containers/0/resources/limits/ephemeral-storage")
                .and_then(Value::as_str),
            Some("50Gi")
        );
        assert_eq!(
            body.pointer("/spec/template/spec/volumes/0/emptyDir/sizeLimit")
                .and_then(Value::as_str),
            Some("40Gi")
        );
        assert_eq!(
            body.pointer("/spec/template/spec/imagePullSecrets/0/name")
                .and_then(Value::as_str),
            Some("ghcr-creds")
        );
        assert_eq!(
            body.pointer("/spec/template/spec/securityContext/runAsNonRoot")
                .and_then(Value::as_bool),
            Some(true)
        );
    }
}
