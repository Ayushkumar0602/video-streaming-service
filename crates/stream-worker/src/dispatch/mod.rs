//! Non-blocking, SSRF-safe push dispatch bridge for external [`ComputeExecutor`] backends.

pub use stream_storage::aws_creds;

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use stream_core::{
    ComputeAttachmentSpec, ComputeDispatchRequest, ComputeExecutor, CoreError, CoreResult,
    DiagnosticLogEntry, DiagnosticsLogStore, JobDispatcherPort, MetricsRecorder,
    NoopMetricsRecorder,
};
use tokio::sync::Semaphore;

pub use aws_creds::{AwsCredentialChain, ResolvedAwsCredentials};

use crate::adapters::{
    build_compute_http_client, build_compute_http_client_with_timeout,
    http_webhook::configured_webhook_timeout_secs, http_webhook::ExternalWebhookExecutor,
    kubernetes::KubernetesJobExecutor, kubernetes::KubernetesJobTemplate, EcsTaskExecutor,
    EcsTaskRuntimeConfig, KubernetesTokenSource,
};
use crate::compute::EmbeddedWorkerExecutor;

/// Default upper bound on concurrent in-flight push dispatch HTTP requests.
pub const DEFAULT_MAX_CONCURRENT_DISPATCHES: usize = 32;

/// Non-blocking bounded bridge dispatching newly queued transcode jobs to external
/// compute backends (Kubernetes Jobs, ECS RunTask, or external HTTP webhooks) without
/// ever blocking or failing upload completion or admin job retry HTTP handlers.
#[derive(Clone)]
pub struct ComputeDispatchBridge {
    allow_private_endpoints: bool,
    webhook_signing_secret: Option<String>,
    semaphore: Arc<Semaphore>,
    metrics: Arc<dyn MetricsRecorder>,
    diagnostics_logs: Option<Arc<dyn DiagnosticsLogStore>>,
    aws_creds: Arc<AwsCredentialChain>,
    k8s_token_source: KubernetesTokenSource,
    shared_http: Arc<reqwest::Client>,
    webhook_http: Arc<reqwest::Client>,
    incluster_http: Option<Arc<reqwest::Client>>,
}

impl fmt::Debug for ComputeDispatchBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeDispatchBridge")
            .field("allow_private_endpoints", &self.allow_private_endpoints)
            .field(
                "webhook_signing_secret",
                &self.webhook_signing_secret.as_ref().map(|_| "[redacted]"),
            )
            .field("available_permits", &self.semaphore.available_permits())
            .finish()
    }
}

impl Default for ComputeDispatchBridge {
    fn default() -> Self {
        Self::new(false)
    }
}

impl ComputeDispatchBridge {
    /// Creates a [`ComputeDispatchBridge`] enforcing `allow_private_endpoints` on all
    /// outbound executor endpoints and bounded to [`DEFAULT_MAX_CONCURRENT_DISPATCHES`].
    pub fn new(allow_private_endpoints: bool) -> Self {
        Self::try_new(allow_private_endpoints)
            .expect("failed to initialize SSRF-safe ComputeDispatchBridge")
    }

    /// Fallible constructor for [`ComputeDispatchBridge`], failing closed on HTTP client errors.
    pub fn try_new(allow_private_endpoints: bool) -> CoreResult<Self> {
        let shared_http = build_compute_http_client(allow_private_endpoints, None)?;
        let webhook_timeout_secs = configured_webhook_timeout_secs();
        let webhook_http = build_compute_http_client_with_timeout(
            allow_private_endpoints,
            None,
            webhook_timeout_secs,
        )?;
        let incluster_http = if !allow_private_endpoints {
            Some(Arc::new(build_compute_http_client(true, None)?))
        } else {
            None
        };
        let aws_creds = Arc::new(AwsCredentialChain::try_new()?);
        Ok(Self {
            allow_private_endpoints,
            webhook_signing_secret: env_non_empty("STREAM_DISPATCH_WEBHOOK_SECRET"),
            semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_DISPATCHES)),
            metrics: Arc::new(NoopMetricsRecorder),
            diagnostics_logs: None,
            aws_creds,
            k8s_token_source: KubernetesTokenSource::in_cluster_default(),
            shared_http: Arc::new(shared_http),
            webhook_http: Arc::new(webhook_http),
            incluster_http,
        })
    }

    #[cfg(test)]
    pub(crate) fn shared_http_arc(&self) -> Arc<reqwest::Client> {
        Arc::clone(&self.shared_http)
    }

    /// Overrides the AWS credential chain used by ECS dispatch executors.
    pub fn with_aws_credential_chain(mut self, chain: Arc<AwsCredentialChain>) -> Self {
        self.aws_creds = chain;
        self
    }

    /// Overrides the fallback Kubernetes ServiceAccount token/CA source used when
    /// `STREAM_K8S_BEARER_TOKEN` is unset.
    pub fn with_k8s_token_source(mut self, token_source: KubernetesTokenSource) -> Self {
        self.k8s_token_source = token_source;
        self
    }

    /// Configures the optional HMAC-SHA256 signing secret used for `external_webhook`
    /// push dispatches (`X-Stream-Signature` / `X-Stream-Timestamp`).
    pub fn with_webhook_secret(mut self, secret: Option<String>) -> Self {
        self.webhook_signing_secret = secret.and_then(|s| non_empty_opt(Some(&s)));
        self
    }

    /// Attaches a [`MetricsRecorder`] for `compute_dispatch_total` observability.
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Attaches a direct [`DiagnosticsLogStore`] sink for environments without a global
    /// `tracing_subscriber` ring log layer.
    pub fn with_diagnostics_logs(mut self, diagnostics_logs: Arc<dyn DiagnosticsLogStore>) -> Self {
        self.diagnostics_logs = Some(diagnostics_logs);
        self
    }

    /// Overrides the maximum number of concurrent in-flight push dispatches (minimum 1).
    pub fn with_max_concurrent_dispatches(mut self, max_concurrent: usize) -> Self {
        self.semaphore = Arc::new(Semaphore::new(max_concurrent.max(1)));
        self
    }

    /// Returns whether private/loopback compute dispatch endpoints are permitted.
    pub fn allow_private_endpoints(&self) -> bool {
        self.allow_private_endpoints
    }

    /// Builds the concrete SSRF-validated [`ComputeExecutor`] selected by `spec.worker_executor`.
    pub fn build_executor(
        &self,
        spec: &ComputeAttachmentSpec,
    ) -> CoreResult<Arc<dyn ComputeExecutor>> {
        let kind = normalized_executor_kind(&spec.worker_executor);
        match kind.as_str() {
            "embedded" => Ok(Arc::new(EmbeddedWorkerExecutor)),
            "kubernetes_job" | "eks" => {
                let (api_server_url, trusted_incluster) = if let Some(explicit) =
                    non_empty_opt(spec.k8s_api_endpoint.as_deref())
                        .or_else(|| env_non_empty("STREAM_K8S_API_ENDPOINT"))
                {
                    (explicit, false)
                } else if let Some(host) = env_non_empty("KUBERNETES_SERVICE_HOST") {
                    let port = env_non_empty("KUBERNETES_SERVICE_PORT")
                        .unwrap_or_else(|| "443".to_string());
                    (format_k8s_service_endpoint(&host, &port), true)
                } else {
                    return Err(CoreError::Validation(
                        "kubernetes_job executor requires k8s_api_endpoint or STREAM_K8S_API_ENDPOINT".into(),
                    ));
                };
                let namespace = non_empty_opt(spec.k8s_namespace.as_deref())
                    .unwrap_or_else(|| "default".to_string());
                let image = non_empty_opt(spec.worker_image.as_deref()).ok_or_else(|| {
                    CoreError::Validation("kubernetes_job executor requires worker_image".into())
                })?;
                let bearer_token = env_non_empty("STREAM_K8S_BEARER_TOKEN");
                let service_account =
                    non_empty_opt(spec.k8s_service_account.as_deref()).or_else(|| {
                        spec.autoscaling_hints
                            .get("service_account")
                            .and_then(|s| non_empty_opt(Some(s.as_str())))
                    });
                let template = KubernetesJobTemplate {
                    env_from_secrets: spec.k8s_env_from_secrets.clone(),
                    env_from_configmaps: spec.k8s_env_from_configmaps.clone(),
                    image_pull_secrets: spec.k8s_image_pull_secrets.clone(),
                    cpu_request: spec.k8s_cpu_request.clone(),
                    cpu_limit: spec.k8s_cpu_limit.clone(),
                    memory_request: spec.k8s_memory_request.clone(),
                    memory_limit: spec.k8s_memory_limit.clone(),
                    ephemeral_storage_request: spec.k8s_ephemeral_storage_request.clone(),
                    ephemeral_storage_limit: spec.k8s_ephemeral_storage_limit.clone(),
                    scratch_mount_path: spec
                        .k8s_scratch_dir_env
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned),
                    scratch_dir_env: spec.k8s_scratch_dir_env.clone(),
                    scratch_size_limit: spec.k8s_scratch_size_limit.clone(),
                    node_selector: spec.k8s_node_selector.clone(),
                    run_as_non_root: true,
                    run_as_user: spec.k8s_run_as_user,
                    ttl_seconds_after_finished: spec.k8s_ttl_seconds_after_finished.unwrap_or(3600),
                    active_deadline_secs: spec.k8s_active_deadline_secs,
                    ca_cert_pem: non_empty_opt(spec.k8s_ca_cert_pem.as_deref())
                        .or_else(|| env_non_empty("STREAM_K8S_CA_CERT_PEM")),
                };

                let reused_http = if trusted_incluster && !self.allow_private_endpoints {
                    self.incluster_http.as_ref().map(|c| c.as_ref().clone())
                } else {
                    Some(self.shared_http.as_ref().clone())
                };
                let exec = KubernetesJobExecutor::with_template_options(
                    api_server_url,
                    namespace,
                    image,
                    bearer_token.clone(),
                    service_account,
                    template,
                    self.allow_private_endpoints,
                    trusted_incluster,
                    reused_http,
                )?;
                let exec = if bearer_token.is_none() {
                    exec.with_token_source(self.k8s_token_source.clone())?
                } else {
                    exec
                };
                Ok(Arc::new(exec))
            }
            "ecs_task" | "ecs" => {
                let cluster = non_empty_opt(spec.ecs_cluster.as_deref()).ok_or_else(|| {
                    CoreError::Validation("ecs_task executor requires ecs_cluster".into())
                })?;
                let task_definition = non_empty_opt(spec.ecs_task_definition.as_deref())
                    .ok_or_else(|| {
                        CoreError::Validation(
                            "ecs_task executor requires ecs_task_definition".into(),
                        )
                    })?;
                let container_name = non_empty_opt(spec.ecs_container_name.as_deref())
                    .unwrap_or_else(|| "worker".to_string());
                let region = non_empty_opt(spec.ecs_region.as_deref())
                    .or_else(|| {
                        spec.autoscaling_hints
                            .get("region")
                            .and_then(|s| non_empty_opt(Some(s.as_str())))
                    })
                    .or_else(|| env_non_empty("STREAM_ECS_REGION"))
                    .or_else(|| env_non_empty("AWS_REGION"))
                    .or_else(|| env_non_empty("AWS_DEFAULT_REGION"))
                    .unwrap_or_else(|| "us-east-1".to_string());
                let endpoint_url = non_empty_opt(spec.webhook_url.as_deref())
                    .or_else(|| env_non_empty("STREAM_ECS_ENDPOINT_URL"))
                    .unwrap_or_else(|| format!("https://ecs.{region}.amazonaws.com"));

                let runtime = EcsTaskRuntimeConfig {
                    launch_type: spec.ecs_launch_type.clone(),
                    spot_fallback: spec.ecs_spot_fallback,
                    subnets: if spec.ecs_subnets.is_empty() {
                        env_csv("STREAM_ECS_SUBNETS")
                    } else {
                        spec.ecs_subnets.clone()
                    },
                    security_groups: if spec.ecs_security_groups.is_empty() {
                        env_csv("STREAM_ECS_SECURITY_GROUPS")
                    } else {
                        spec.ecs_security_groups.clone()
                    },
                    assign_public_ip: spec.ecs_assign_public_ip,
                    cpu: spec.ecs_task_cpu.clone(),
                    memory: spec.ecs_task_memory.clone(),
                    ephemeral_storage_gib: spec.ecs_ephemeral_storage_gib,
                };

                let exec = EcsTaskExecutor::new(
                    endpoint_url,
                    cluster,
                    task_definition,
                    container_name,
                    self.allow_private_endpoints,
                )?
                .with_region(region)
                .with_runtime_config(runtime)
                .with_credential_chain(Arc::clone(&self.aws_creds))
                .with_http_client(self.shared_http.as_ref().clone());
                exec.validate_runtime()?;
                Ok(Arc::new(exec))
            }
            "external_webhook" | "webhook" => {
                let endpoint_url = non_empty_opt(spec.webhook_url.as_deref()).ok_or_else(|| {
                    CoreError::Validation("external_webhook executor requires webhook_url".into())
                })?;
                let bearer_token = env_non_empty("STREAM_DISPATCH_WEBHOOK_TOKEN");
                let job_token_secret = [
                    "STREAM_DISPATCH_WEBHOOK_SECRET",
                    "STREAM_WORKER_CONTROL_TOKEN",
                ]
                .into_iter()
                .find_map(|key| {
                    env_non_empty(key).filter(|s| s.len() >= stream_core::MIN_HMAC_SECRET_BYTES)
                });
                let executor = ExternalWebhookExecutor::new(
                    endpoint_url,
                    bearer_token,
                    self.allow_private_endpoints,
                )?
                .with_http_client(self.webhook_http.as_ref().clone())
                .with_hmac_secret(self.webhook_signing_secret.clone())
                .with_signed_envelope_config(
                    spec.webhook_envelope_mode.clone(),
                    env_non_empty("STREAM_CONTROL_PLANE_INTERNAL_URL"),
                    job_token_secret,
                );

                Ok(Arc::new(executor))
            }
            other => Err(CoreError::Validation(format!(
                "unsupported worker_executor '{other}'"
            ))),
        }
    }

    /// Asynchronously dispatches `req` to the executor configured by `spec` after a job
    /// has been durably committed to the queue. Never blocks or fails the caller.
    pub fn notify_job_enqueued(&self, spec: ComputeAttachmentSpec, req: ComputeDispatchRequest) {
        let executor_label = normalized_executor_kind(&spec.worker_executor);
        if req.job_id.trim().is_empty() || req.video_id.trim().is_empty() {
            tracing::warn!(
                target: "stream_worker::dispatch",
                executor = %executor_label,
                "ignoring compute dispatch request with empty job_id or video_id"
            );
            return;
        }
        if executor_label == "embedded" {
            tracing::debug!(
                target: "stream_worker::dispatch",
                job_id = %req.job_id,
                video_id = %req.video_id,
                "embedded worker executor active; skipping external push dispatch"
            );
            return;
        }

        let permit = match Arc::clone(&self.semaphore).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                self.record_failure(
                    &executor_label,
                    &req,
                    "push dispatch bridge concurrency limit reached; dropping eager push (job remains queued in DB)",
                );
                return;
            }
        };

        let executor = match self.build_executor(&spec) {
            Ok(exec) => exec,
            Err(err) => {
                self.record_failure(
                    &executor_label,
                    &req,
                    &format!("invalid compute dispatch configuration: {err}"),
                );
                return;
            }
        };

        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.record_failure(
                executor.executor_name(),
                &req,
                "no active Tokio runtime available for async compute dispatch",
            );
            return;
        };

        let bridge = self.clone();
        handle.spawn(async move {
            let _permit = permit;
            let exec_name = executor.executor_name();
            let job_id = req.job_id.clone();
            let video_id = req.video_id.clone();
            match executor.dispatch_job(req.clone()).await {
                Ok(receipt) => {
                    bridge
                        .metrics
                        .record_compute_dispatch(exec_name, "compute_dispatch_ok");
                    tracing::info!(
                        target: "stream_worker::dispatch",
                        executor = %receipt.executor,
                        execution_ref = %receipt.execution_ref,
                        job_id = %job_id,
                        video_id = %video_id,
                        "dispatched transcode job to external compute executor"
                    );
                }
                Err(err) => {
                    bridge.record_failure(exec_name, &req, &err.to_string());
                }
            }
        });
    }

    fn record_failure(&self, executor: &str, req: &ComputeDispatchRequest, reason: &str) {
        self.metrics
            .record_compute_dispatch(executor, "compute_dispatch_failed");
        let msg = format!(
            "compute push dispatch failed for job '{}' video '{}' via '{}': {}",
            req.job_id, req.video_id, executor, reason
        );
        tracing::warn!(
            target: "stream_worker::dispatch",
            executor = %executor,
            job_id = %req.job_id,
            video_id = %req.video_id,
            reason = %reason,
            "{msg}"
        );
        if let Some(logs) = &self.diagnostics_logs {
            logs.push(DiagnosticLogEntry {
                timestamp: Utc::now(),
                level: "WARN".to_string(),
                target: "stream_worker::dispatch".to_string(),
                message: msg,
            });
        }
    }
}

#[async_trait]
impl JobDispatcherPort for ComputeDispatchBridge {
    fn notify_job_enqueued(&self, spec: ComputeAttachmentSpec, req: ComputeDispatchRequest) {
        ComputeDispatchBridge::notify_job_enqueued(self, spec, req);
    }
}

fn normalized_executor_kind(raw: &str) -> String {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        "embedded".to_string()
    } else {
        trimmed
    }
}

fn non_empty_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn env_non_empty(var: &str) -> Option<String> {
    std::env::var(var)
        .ok()
        .and_then(|val| non_empty_opt(Some(&val)))
}

fn env_csv(var: &str) -> Vec<String> {
    let Some(raw) = env_non_empty(var) else {
        return Vec::new();
    };
    raw.split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn format_k8s_service_endpoint(host: &str, port: &str) -> String {
    let trimmed_host = host.trim();
    let trimmed_port = port.trim();
    if trimmed_host.contains(':') && !trimmed_host.starts_with('[') {
        format!("https://[{trimmed_host}]:{trimmed_port}")
    } else {
        format!("https://{trimmed_host}:{trimmed_port}")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[derive(Default)]
    struct TestMetrics {
        events: Mutex<Vec<(String, String)>>,
    }

    impl MetricsRecorder for TestMetrics {
        fn record_compute_dispatch(&self, executor: &str, outcome: &str) {
            self.events
                .lock()
                .unwrap()
                .push((executor.to_string(), outcome.to_string()));
        }
    }

    #[derive(Default)]
    struct TestLogs {
        entries: Mutex<Vec<DiagnosticLogEntry>>,
    }

    impl DiagnosticsLogStore for TestLogs {
        fn push(&self, entry: DiagnosticLogEntry) {
            self.entries.lock().unwrap().push(entry);
        }

        fn recent(&self, limit: usize) -> Vec<DiagnosticLogEntry> {
            self.entries
                .lock()
                .unwrap()
                .iter()
                .rev()
                .take(limit)
                .cloned()
                .collect()
        }
    }

    async fn spawn_one_shot_http_server(
        status_line: &'static str,
        response_body: &'static str,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let reqs_clone = Arc::clone(&requests);

        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let text = String::from_utf8_lossy(&buf[..n]).to_string();
                reqs_clone.lock().unwrap().push(text);
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            }
        });
        (format!("http://{addr}"), requests)
    }

    #[test]
    fn build_executor_selects_variants_and_enforces_ssrf() {
        let strict_bridge = ComputeDispatchBridge::new(false);
        let embedded = ComputeAttachmentSpec::default();
        assert_eq!(
            strict_bridge
                .build_executor(&embedded)
                .unwrap()
                .executor_name(),
            "embedded"
        );

        let local_webhook = ComputeAttachmentSpec {
            worker_executor: "external_webhook".into(),
            webhook_url: Some("http://127.0.0.1:9000/hook".into()),
            ..Default::default()
        };
        assert!(strict_bridge.build_executor(&local_webhook).is_err());

        let private_bridge = ComputeDispatchBridge::new(true);
        assert_eq!(
            private_bridge
                .build_executor(&local_webhook)
                .unwrap()
                .executor_name(),
            "external_webhook"
        );

        let k8s_spec = ComputeAttachmentSpec {
            worker_executor: "eks".into(),
            k8s_api_endpoint: Some("http://127.0.0.1:6443".into()),
            worker_image: Some("ghcr.io/stream/worker:v1".into()),
            ..Default::default()
        };
        assert_eq!(
            private_bridge
                .build_executor(&k8s_spec)
                .unwrap()
                .executor_name(),
            "eks"
        );

        let mut hints = BTreeMap::new();
        hints.insert("region".into(), "eu-west-1".into());
        let ecs_missing_subnets = ComputeAttachmentSpec {
            worker_executor: "ecs".into(),
            ecs_cluster: Some("prod-cluster".into()),
            ecs_task_definition: Some("stream-worker:3".into()),
            autoscaling_hints: hints.clone(),
            ..Default::default()
        };
        assert!(strict_bridge.build_executor(&ecs_missing_subnets).is_err());

        let ecs_spec = ComputeAttachmentSpec {
            worker_executor: "ecs".into(),
            ecs_cluster: Some("prod-cluster".into()),
            ecs_task_definition: Some("stream-worker:3".into()),
            ecs_subnets: vec!["subnet-1".into()],
            autoscaling_hints: hints,
            ..Default::default()
        };
        assert_eq!(
            strict_bridge
                .build_executor(&ecs_spec)
                .unwrap()
                .executor_name(),
            "ecs"
        );
    }

    #[tokio::test]
    async fn dispatch_bridge_posts_k8s_and_ecs_payloads() {
        let (k8s_url, k8s_reqs) =
            spawn_one_shot_http_server("201 Created", r#"{"metadata":{"name":"job-1"}}"#).await;
        let (ecs_url, ecs_reqs) = spawn_one_shot_http_server(
            "200 OK",
            r#"{"tasks":[{"taskArn":"arn:aws:ecs:us-east-1:123:task/abc"}]}"#,
        )
        .await;

        let metrics = Arc::new(TestMetrics::default());
        let bridge = ComputeDispatchBridge::new(true)
            .with_metrics(metrics.clone())
            .with_k8s_token_source(KubernetesTokenSource::static_token("k8s-bridge-tok"))
            .with_aws_credential_chain(Arc::new(AwsCredentialChain::from_static(
                ResolvedAwsCredentials {
                    access_key_id: "AKIA_BRIDGE_TEST".into(),
                    secret_access_key: "secret-bridge-test".into(),
                    session_token: Some("sess-bridge-test".into()),
                    expires_at: None,
                },
            )));

        bridge.notify_job_enqueued(
            ComputeAttachmentSpec {
                worker_executor: "kubernetes_job".into(),
                k8s_api_endpoint: Some(k8s_url),
                k8s_namespace: Some("media".into()),
                worker_image: Some("ghcr.io/stream/worker:latest".into()),
                ..Default::default()
            },
            ComputeDispatchRequest {
                job_id: "job_k8s_1".into(),
                video_id: "vid_k8s_1".into(),
                storage_location: "r2".into(),
                tenant_id: Some("tenant-1".into()),
                attempt: Some(1),
                dispatch_generation: None,
            },
        );

        bridge.notify_job_enqueued(
            ComputeAttachmentSpec {
                worker_executor: "ecs_task".into(),
                ecs_cluster: Some("vod-cluster".into()),
                ecs_task_definition: Some("vod-worker:7".into()),
                ecs_subnets: vec!["subnet-ecs-1".into()],
                webhook_url: Some(ecs_url),
                ..Default::default()
            },
            ComputeDispatchRequest {
                job_id: "job_ecs_1".into(),
                video_id: "vid_ecs_1".into(),
                storage_location: "s3".into(),
                tenant_id: None,
                attempt: Some(1),
                dispatch_generation: None,
            },
        );

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while metrics.events.lock().unwrap().len() < 2 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        }

        let k8s_raw = k8s_reqs.lock().unwrap()[0].clone();
        assert!(k8s_raw.contains("POST /apis/batch/v1/namespaces/media/jobs"));
        assert!(k8s_raw.contains("job_k8s_1"));

        let ecs_raw = ecs_reqs.lock().unwrap()[0].clone();
        assert!(ecs_raw
            .to_ascii_lowercase()
            .contains("x-amz-target: amazonecsv20141113.runtask"));
        assert!(ecs_raw
            .to_ascii_lowercase()
            .contains("x-amz-security-token: sess-bridge-test"));
        assert!(ecs_raw
            .to_ascii_lowercase()
            .contains("authorization: aws4-hmac-sha256 credential=akia_bridge_test/"));
        assert!(ecs_raw.contains("vod-cluster"));
        assert!(ecs_raw.contains("job_ecs_1"));
    }

    #[tokio::test]
    async fn dispatch_bridge_signs_external_webhook_payload_with_hmac() {
        let (hook_url, hook_reqs) =
            spawn_one_shot_http_server("200 OK", r#"{"execution_ref":"ext-signed-1"}"#).await;
        let metrics = Arc::new(TestMetrics::default());
        let secret = "dispatch-hmac-signing-secret";
        let bridge = ComputeDispatchBridge::new(true)
            .with_webhook_secret(Some(secret.into()))
            .with_metrics(metrics.clone());

        bridge.notify_job_enqueued(
            ComputeAttachmentSpec {
                worker_executor: "external_webhook".into(),
                webhook_url: Some(format!("{hook_url}/dispatch")),
                ..Default::default()
            },
            ComputeDispatchRequest {
                job_id: "job_signed_1".into(),
                video_id: "vid_signed_1".into(),
                storage_location: "r2".into(),
                tenant_id: Some("tenant-s".into()),
                attempt: None,
                dispatch_generation: None,
            },
        );

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while metrics.events.lock().unwrap().is_empty() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        }

        let raw = hook_reqs.lock().unwrap()[0].clone();
        let (headers_part, body_part) = raw.split_once("\r\n\r\n").unwrap();
        let mut ts_header = None;
        let mut sig_header = None;
        for line in headers_part.lines() {
            if let Some((k, v)) = line.split_once(':') {
                if k.eq_ignore_ascii_case("x-stream-timestamp") {
                    ts_header = Some(v.trim().to_string());
                } else if k.eq_ignore_ascii_case("x-stream-signature") {
                    sig_header = Some(v.trim().to_string());
                }
            }
        }
        let ts = ts_header.expect("X-Stream-Timestamp must be sent");
        let sig = sig_header.expect("X-Stream-Signature must be sent");
        let expected = crate::webhook::HttpWebhookNotifier::sign_payload_with_timestamp(
            secret,
            &ts,
            body_part.as_bytes(),
        );
        assert_eq!(sig, expected);
    }

    #[tokio::test]
    async fn dispatch_bridge_drops_without_blocking_when_semaphore_saturated() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_clone = Arc::clone(&accepted);
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                accepted_clone.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    let _ = socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                        .await;
                });
            }
        });

        let metrics = Arc::new(TestMetrics::default());
        let logs = Arc::new(TestLogs::default());
        let bridge = ComputeDispatchBridge::new(true)
            .with_max_concurrent_dispatches(1)
            .with_metrics(metrics.clone())
            .with_diagnostics_logs(logs.clone());

        let spec = ComputeAttachmentSpec {
            worker_executor: "external_webhook".into(),
            webhook_url: Some(format!("http://{addr}/hook")),
            ..Default::default()
        };

        for idx in 0..3 {
            bridge.notify_job_enqueued(
                spec.clone(),
                ComputeDispatchRequest {
                    job_id: format!("job_{idx}"),
                    video_id: format!("vid_{idx}"),
                    storage_location: "local".into(),
                    tenant_id: None,
                    attempt: None,
                    dispatch_generation: None,
                },
            );
        }

        let recorded = metrics.events.lock().unwrap().clone();
        assert_eq!(recorded.len(), 2);
        assert!(recorded
            .iter()
            .all(|(_, outcome)| outcome == "compute_dispatch_failed"));
        assert_eq!(logs.recent(10).len(), 2);

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while metrics.events.lock().unwrap().len() < 3 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn dispatch_bridge_reuses_http_client() {
        let bridge = ComputeDispatchBridge::new(false);
        let cloned = bridge.clone();
        assert!(Arc::ptr_eq(
            &bridge.shared_http_arc(),
            &cloned.shared_http_arc()
        ));
        assert_eq!(
            format_k8s_service_endpoint("fd00::1", "6443"),
            "https://[fd00::1]:6443"
        );
        assert_eq!(
            format_k8s_service_endpoint("10.96.0.1", "443"),
            "https://10.96.0.1:443"
        );

        let hard_spec = ComputeAttachmentSpec {
            worker_executor: "kubernetes_job".into(),
            k8s_api_endpoint: Some("https://10.0.0.10:6443".into()),
            worker_image: Some("ghcr.io/stream/worker:v1".into()),
            ..Default::default()
        };
        assert!(
            bridge.build_executor(&hard_spec).is_err(),
            "manifest private K8s API endpoint must fail SSRF check when allow_private_endpoints = false"
        );
        let trusted_exec = KubernetesJobExecutor::with_template_options(
            format_k8s_service_endpoint("10.96.0.1", "443"),
            "default",
            "ghcr.io/stream/worker:v1",
            Some("tok".into()),
            None,
            KubernetesJobTemplate::default(),
            false,
            true,
            None,
        );
        assert!(
            trusted_exec.is_ok(),
            "env-sourced in-cluster KUBERNETES_SERVICE_HOST must bypass public-IP SSRF guard"
        );
    }
}
