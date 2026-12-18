//! CNCF Kubernetes `batch/v1` Job adapter (works uniformly on EKS, GKE, AKS, k3s, bare-metal K8s).

use std::collections::BTreeMap;
use std::fmt;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use reqwest::StatusCode;
use serde_json::{json, Value};
use stream_core::{
    validate_webhook_target_url, ComputeDispatchReceipt, ComputeDispatchRequest, ComputeExecutor,
    CoreError, CoreResult,
};
use tokio::sync::RwLock;
use tracing::info;

use super::build_compute_http_client;

/// Standard Kubernetes projected ServiceAccount bearer token path.
pub const DEFAULT_K8S_SA_TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
/// Standard Kubernetes projected ServiceAccount CA certificate path.
pub const DEFAULT_K8S_SA_CA_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
/// Default maximum cache lifetime before re-checking projected ServiceAccount files.
pub const DEFAULT_K8S_TOKEN_RELOAD_TTL: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct CachedFileToken {
    token: String,
    modified: Option<SystemTime>,
    len: u64,
    loaded_at: Instant,
}

/// Resolves Kubernetes API bearer tokens and CA certificates from either an explicit
/// static token (`STREAM_K8S_BEARER_TOKEN`) or projected ServiceAccount files on disk,
/// automatically reloading whenever file metadata changes or the reload TTL elapses.
#[derive(Clone)]
pub struct KubernetesTokenSource {
    static_token: Option<String>,
    token_path: PathBuf,
    ca_cert_path: PathBuf,
    custom_paths_configured: bool,
    reload_ttl: Duration,
    cached_token: Arc<RwLock<Option<CachedFileToken>>>,
}

impl fmt::Debug for KubernetesTokenSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KubernetesTokenSource")
            .field(
                "static_token",
                &self.static_token.as_ref().map(|_| "[redacted]"),
            )
            .field("token_path", &self.token_path)
            .field("ca_cert_path", &self.ca_cert_path)
            .field("custom_paths_configured", &self.custom_paths_configured)
            .field("reload_ttl", &self.reload_ttl)
            .finish()
    }
}

impl Default for KubernetesTokenSource {
    fn default() -> Self {
        Self::in_cluster_default()
    }
}

impl KubernetesTokenSource {
    /// Creates a token source pinned to an explicit static bearer token.
    pub fn static_token(token: impl Into<String>) -> Self {
        let static_token = Some(token.into())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self {
            static_token,
            token_path: PathBuf::from(DEFAULT_K8S_SA_TOKEN_PATH),
            ca_cert_path: PathBuf::from(DEFAULT_K8S_SA_CA_PATH),
            custom_paths_configured: false,
            reload_ttl: DEFAULT_K8S_TOKEN_RELOAD_TTL,
            cached_token: Arc::new(RwLock::new(None)),
        }
    }

    /// Creates a token source reading the default in-cluster Kubernetes projected files.
    pub fn in_cluster_default() -> Self {
        Self {
            static_token: None,
            token_path: PathBuf::from(DEFAULT_K8S_SA_TOKEN_PATH),
            ca_cert_path: PathBuf::from(DEFAULT_K8S_SA_CA_PATH),
            custom_paths_configured: false,
            reload_ttl: DEFAULT_K8S_TOKEN_RELOAD_TTL,
            cached_token: Arc::new(RwLock::new(None)),
        }
    }

    /// Creates a token source reading projected ServiceAccount `token` and `ca.crt` files
    /// from custom paths (useful for testing or non-default mount paths).
    pub fn from_files(token_path: impl Into<PathBuf>, ca_cert_path: impl Into<PathBuf>) -> Self {
        Self {
            static_token: None,
            token_path: token_path.into(),
            ca_cert_path: ca_cert_path.into(),
            custom_paths_configured: true,
            reload_ttl: DEFAULT_K8S_TOKEN_RELOAD_TTL,
            cached_token: Arc::new(RwLock::new(None)),
        }
    }

    /// Uses `bearer_token` if non-empty, otherwise falls back to the in-cluster projected files.
    pub fn from_optional_static(bearer_token: Option<String>) -> Self {
        match bearer_token
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        {
            Some(tok) => Self::static_token(tok),
            None => Self::in_cluster_default(),
        }
    }

    /// Overrides the cache TTL before re-reading projected token/CA files from disk.
    pub fn with_reload_ttl(mut self, ttl: Duration) -> Self {
        self.reload_ttl = ttl;
        self
    }

    /// Returns the configured ServiceAccount token file path.
    pub fn token_path(&self) -> &Path {
        &self.token_path
    }

    /// Returns the configured ServiceAccount CA certificate file path.
    pub fn ca_cert_path(&self) -> &Path {
        &self.ca_cert_path
    }

    /// Resolves the current bearer token, reloading from disk if mtime/length changed or TTL elapsed.
    pub async fn resolve_token(&self) -> CoreResult<Option<String>> {
        if let Some(ref tok) = self.static_token {
            return Ok(Some(tok.clone()));
        }

        let meta = match tokio::fs::metadata(&self.token_path).await {
            Ok(m) => m,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Err(CoreError::External(format!(
                    "Kubernetes ServiceAccount token file '{}' not found (failing closed): {err}",
                    self.token_path.display()
                )));
            }
            Err(err) => {
                return Err(CoreError::External(format!(
                    "failed inspecting Kubernetes ServiceAccount token file '{}': {err}",
                    self.token_path.display()
                )));
            }
        };

        let modified = meta.modified().ok();
        let len = meta.len();

        {
            let guard = self.cached_token.read().await;
            if let Some(ref cached) = *guard {
                if cached.modified == modified
                    && cached.len == len
                    && cached.loaded_at.elapsed() < self.reload_ttl
                {
                    return Ok(Some(cached.token.clone()));
                }
            }
        }

        let mut write_guard = self.cached_token.write().await;
        if let Some(ref cached) = *write_guard {
            if cached.modified == modified
                && cached.len == len
                && cached.loaded_at.elapsed() < self.reload_ttl
            {
                return Ok(Some(cached.token.clone()));
            }
        }

        let raw = tokio::fs::read_to_string(&self.token_path)
            .await
            .map_err(|err| {
                CoreError::External(format!(
                    "failed reading Kubernetes ServiceAccount token file '{}': {err}",
                    self.token_path.display()
                ))
            })?;
        let token = raw.trim().to_string();
        if token.is_empty() {
            return Err(CoreError::External(format!(
                "Kubernetes ServiceAccount token file '{}' is empty",
                self.token_path.display()
            )));
        }

        *write_guard = Some(CachedFileToken {
            token: token.clone(),
            modified,
            len,
            loaded_at: Instant::now(),
        });
        Ok(Some(token))
    }

    /// Reads `ca.crt` synchronously if present on disk (returns `Ok(None)` if absent).
    pub fn read_ca_cert_pem_sync(&self) -> CoreResult<Option<String>> {
        match std::fs::read_to_string(&self.ca_cert_path) {
            Ok(raw) => {
                let trimmed = raw.trim().to_string();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(trimmed))
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(CoreError::External(format!(
                "failed reading Kubernetes ServiceAccount CA file '{}': {err}",
                self.ca_cert_path.display()
            ))),
        }
    }
}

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
    pub scratch_dir_env: Option<String>,
    pub scratch_size_limit: Option<String>,
    pub node_selector: BTreeMap<String, String>,
    pub run_as_non_root: bool,
    pub run_as_user: Option<u64>,
    pub ttl_seconds_after_finished: u32,
    pub active_deadline_secs: Option<u64>,
    pub ca_cert_pem: Option<String>,
}

struct CachedK8sHttp {
    client: reqwest::Client,
    ca_modified: Option<SystemTime>,
    ca_len: u64,
    ca_present: bool,
    checked_at: Instant,
}

/// Dispatches each transcode job as an idempotent Kubernetes `batch/v1` `Job`
/// running `stream-server --mode worker-once --job-id <job_id>`.
#[derive(Clone)]
pub struct KubernetesJobExecutor {
    api_server_url: String,
    namespace: String,
    image: String,
    token_source: KubernetesTokenSource,
    service_account: Option<String>,
    template: KubernetesJobTemplate,
    allow_private_endpoints: bool,
    shared_http: Option<reqwest::Client>,
    http_state: Arc<RwLock<CachedK8sHttp>>,
}

impl fmt::Debug for KubernetesJobExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KubernetesJobExecutor")
            .field("api_server_url", &self.api_server_url)
            .field("namespace", &self.namespace)
            .field("image", &self.image)
            .field("token_source", &self.token_source)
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
        Self::with_template_options(
            api_server_url,
            namespace,
            image,
            bearer_token,
            service_account,
            template,
            allow_private_endpoints,
            false,
            None,
        )
    }

    /// Creates a `KubernetesJobExecutor` for either a user/manifest endpoint (`trusted_incluster = false`)
    /// or the pod-injected in-cluster `KUBERNETES_SERVICE_HOST` endpoint (`trusted_incluster = true`,
    /// exempt from public-IP SSRF checks while still enforcing HTTPS and non-IMDS safety).
    #[allow(clippy::too_many_arguments)]
    pub fn with_template_options(
        api_server_url: impl Into<String>,
        namespace: impl Into<String>,
        image: impl Into<String>,
        bearer_token: Option<String>,
        service_account: Option<String>,
        template: KubernetesJobTemplate,
        allow_private_endpoints: bool,
        trusted_incluster: bool,
        shared_http: Option<reqwest::Client>,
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
        let effective_allow_private = allow_private_endpoints || trusted_incluster;
        validate_webhook_target_url(
            "kubernetes.api_server_url",
            &api_server_url,
            effective_allow_private,
        )?;
        if trusted_incluster && !api_server_url.starts_with("https://") {
            return Err(CoreError::Validation(
                "kubernetes.api_server_url in-cluster service endpoint must use https://".into(),
            ));
        }
        let token_source = KubernetesTokenSource::from_optional_static(bearer_token);
        let http_state = build_initial_http_state(
            effective_allow_private,
            &template,
            &token_source,
            shared_http.as_ref(),
        )?;
        Ok(Self {
            api_server_url,
            namespace,
            image,
            token_source,
            service_account,
            template,
            allow_private_endpoints: effective_allow_private,
            shared_http,
            http_state: Arc::new(RwLock::new(http_state)),
        })
    }

    /// Overrides the [`KubernetesTokenSource`] (for example, pointing to custom projected
    /// ServiceAccount `token` and `ca.crt` paths in tests) and reloads the HTTP client CA trust.
    pub fn with_token_source(mut self, token_source: KubernetesTokenSource) -> CoreResult<Self> {
        let http_state = build_initial_http_state(
            self.allow_private_endpoints,
            &self.template,
            &token_source,
            self.shared_http.as_ref(),
        )?;
        self.token_source = token_source;
        self.http_state = Arc::new(RwLock::new(http_state));
        Ok(self)
    }

    async fn resolve_http_client(&self) -> CoreResult<reqwest::Client> {
        if self
            .template
            .ca_cert_pem
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
        {
            return Ok(self.http_state.read().await.client.clone());
        }

        let meta_res = tokio::fs::metadata(self.token_source.ca_cert_path()).await;
        let (ca_present, ca_modified, ca_len) = match meta_res {
            Ok(m) => (true, m.modified().ok(), m.len()),
            Err(err) if err.kind() == ErrorKind::NotFound => (false, None, 0),
            Err(err) => {
                return Err(CoreError::External(format!(
                    "failed inspecting Kubernetes ServiceAccount CA file '{}': {err}",
                    self.token_source.ca_cert_path().display()
                )));
            }
        };

        {
            let guard = self.http_state.read().await;
            if guard.ca_present == ca_present
                && guard.ca_modified == ca_modified
                && guard.ca_len == ca_len
                && guard.checked_at.elapsed() < self.token_source.reload_ttl
            {
                return Ok(guard.client.clone());
            }
        }

        let mut write_guard = self.http_state.write().await;
        if write_guard.ca_present == ca_present
            && write_guard.ca_modified == ca_modified
            && write_guard.ca_len == ca_len
            && write_guard.checked_at.elapsed() < self.token_source.reload_ttl
        {
            return Ok(write_guard.client.clone());
        }

        let ca_pem = if ca_present {
            let raw = tokio::fs::read_to_string(self.token_source.ca_cert_path())
                .await
                .map_err(|err| {
                    CoreError::External(format!(
                        "failed reading Kubernetes ServiceAccount CA file '{}': {err}",
                        self.token_source.ca_cert_path().display()
                    ))
                })?;
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            }
        } else {
            None
        };

        let client = if ca_pem.is_none() {
            if let Some(ref shared) = self.shared_http {
                shared.clone()
            } else {
                build_compute_http_client(self.allow_private_endpoints, None)?
            }
        } else {
            build_compute_http_client(self.allow_private_endpoints, ca_pem.as_deref())?
        };
        *write_guard = CachedK8sHttp {
            client: client.clone(),
            ca_modified,
            ca_len,
            ca_present,
            checked_at: Instant::now(),
        };
        Ok(client)
    }

    /// Builds the `batch/v1` `Job` JSON payload (isolated for deterministic testing).
    pub fn build_job_manifest(&self, req: &ComputeDispatchRequest) -> Value {
        let attempt = req.attempt.unwrap_or(1).max(1);
        let job_name = k8s_job_name(&req.job_id, attempt, req.dispatch_generation);
        let scratch_mount = self
            .template
            .scratch_mount_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("/tmp/stream-scratch");
        let scratch_env = self
            .template
            .scratch_dir_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(scratch_mount);
        let mut env_vars = vec![
            json!({ "name": "STREAM_VIDEO_ID", "value": req.video_id }),
            json!({ "name": "STREAM_STORAGE_LOCATION", "value": req.storage_location }),
            json!({ "name": "STREAM_TRANSCODER__RAW_STAGING_DIR", "value": scratch_env }),
            json!({ "name": "TMPDIR", "value": scratch_env }),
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
            "securityContext": {
                "readOnlyRootFilesystem": true,
                "allowPrivilegeEscalation": false,
                "capabilities": { "drop": ["ALL"] }
            },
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

        let scratch_mount_for_vol = self
            .template
            .scratch_mount_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("/tmp/stream-scratch");
        let mut volume_mounts = vec![json!({
            "name": "scratch",
            "mountPath": scratch_mount_for_vol,
        })];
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
        let mut volumes = vec![json!({
            "name": "scratch",
            "emptyDir": Value::Object(empty_dir),
        })];
        if scratch_mount_for_vol != "/tmp" {
            volume_mounts.push(json!({
                "name": "tmp",
                "mountPath": "/tmp",
            }));
            volumes.push(json!({
                "name": "tmp",
                "emptyDir": { "sizeLimit": "128Mi" },
            }));
        }
        container["volumeMounts"] = Value::Array(volume_mounts);

        let mut pod_spec = json!({
            "restartPolicy": "Never",
            "automountServiceAccountToken": false,
            "containers": [container],
            "volumes": volumes,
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
        let mut sc = serde_json::Map::new();
        if self.template.run_as_non_root {
            let uid = self.template.run_as_user.unwrap_or(10001);
            sc.insert("runAsNonRoot".into(), Value::Bool(true));
            sc.insert("runAsUser".into(), Value::Number(uid.into()));
            sc.insert("fsGroup".into(), Value::Number(uid.into()));
        } else if let Some(uid) = self.template.run_as_user {
            sc.insert("runAsUser".into(), Value::Number(uid.into()));
        }
        if !sc.is_empty() {
            sc.insert("seccompProfile".into(), json!({ "type": "RuntimeDefault" }));
            pod_spec["securityContext"] = Value::Object(sc);
        }

        let ttl = if self.template.ttl_seconds_after_finished == 0 {
            3600
        } else {
            self.template.ttl_seconds_after_finished
        };
        let active_deadline = self.template.active_deadline_secs.unwrap_or(3600).max(60);

        let label_job_id = sanitize_k8s_label_value(&req.job_id);
        let label_video_id = sanitize_k8s_label_value(&req.video_id);
        json!({
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": job_name,
                "labels": {
                    "app": "stream-server",
                    "streamstudio.io/job-id": label_job_id,
                    "streamstudio.io/video-id": label_video_id,
                }
            },
            "spec": {
                "backoffLimit": 1,
                "activeDeadlineSeconds": active_deadline,
                "ttlSecondsAfterFinished": ttl,
                "template": {
                    "spec": pod_spec
                }
            }
        })
    }
}

fn build_initial_http_state(
    allow_private_endpoints: bool,
    template: &KubernetesJobTemplate,
    token_source: &KubernetesTokenSource,
    shared_http: Option<&reqwest::Client>,
) -> CoreResult<CachedK8sHttp> {
    let explicit_ca = template
        .ca_cert_pem
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(pem) = explicit_ca {
        let client = build_compute_http_client(allow_private_endpoints, Some(pem))?;
        return Ok(CachedK8sHttp {
            client,
            ca_modified: None,
            ca_len: 0,
            ca_present: true,
            checked_at: Instant::now(),
        });
    }

    let (ca_present, ca_modified, ca_len) = match std::fs::metadata(token_source.ca_cert_path()) {
        Ok(m) => (true, m.modified().ok(), m.len()),
        Err(err) if err.kind() == ErrorKind::NotFound => (false, None, 0),
        Err(err) => {
            return Err(CoreError::External(format!(
                "failed inspecting Kubernetes ServiceAccount CA file '{}': {err}",
                token_source.ca_cert_path().display()
            )));
        }
    };

    let file_ca = token_source.read_ca_cert_pem_sync()?;
    let client = if file_ca.is_none() {
        if let Some(shared) = shared_http {
            shared.clone()
        } else {
            build_compute_http_client(allow_private_endpoints, None)?
        }
    } else {
        build_compute_http_client(allow_private_endpoints, file_ca.as_deref())?
    };
    Ok(CachedK8sHttp {
        client,
        ca_modified,
        ca_len,
        ca_present,
        checked_at: Instant::now(),
    })
}

fn k8s_job_name(job_id: &str, attempt: u32, dispatch_generation: Option<u32>) -> String {
    let suffix = match dispatch_generation.filter(|&g| g > 1) {
        Some(gen_num) => format!("-g{gen_num}a{}", attempt.max(1)),
        None => format!("-a{}", attempt.max(1)),
    };
    let max_prefix = 63usize
        .saturating_sub("stream-worker-".len())
        .saturating_sub(suffix.len());
    let mut safe_job: String = job_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(max_prefix.min(40))
        .collect::<String>()
        .to_ascii_lowercase();
    while safe_job.starts_with('-') {
        safe_job.remove(0);
    }
    while safe_job.ends_with('-') {
        safe_job.pop();
    }
    if safe_job.is_empty() {
        safe_job = "job".to_string();
    }
    format!("stream-worker-{safe_job}{suffix}")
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
        let attempt = req.attempt.unwrap_or(1).max(1);
        let job_name = k8s_job_name(&req.job_id, attempt, req.dispatch_generation);
        let url = format!(
            "{}/apis/batch/v1/namespaces/{}/jobs",
            self.api_server_url, self.namespace
        );
        let body = self.build_job_manifest(&req);

        let client = self.resolve_http_client().await?;
        let token = self.token_source.resolve_token().await?;

        let mut builder = client.post(&url).json(&body);
        if let Some(ref tok) = token {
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

fn sanitize_k8s_label_value(raw: &str) -> String {
    let trimmed = raw.trim();
    let mut cleaned: String = trimmed
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '-'
            }
        })
        .collect();
    while cleaned.starts_with(['-', '_', '.']) {
        cleaned.remove(0);
    }
    while cleaned.ends_with(['-', '_', '.']) {
        cleaned.pop();
    }
    if cleaned == trimmed && !cleaned.is_empty() && cleaned.len() <= 63 {
        return cleaned;
    }
    use sha2::Digest as _;
    let suffix = format!(
        "{:08x}",
        sha2::Sha256::digest(trimmed.as_bytes())[..4]
            .iter()
            .fold(0u32, |acc, &b| (acc << 8) | u32::from(b))
    );
    let max_prefix = 63 - 1 - suffix.len();
    let mut prefix: String = cleaned.chars().take(max_prefix).collect();
    while prefix.ends_with(['-', '_', '.']) {
        prefix.pop();
    }
    if prefix.is_empty() {
        format!("id-{suffix}")
    } else {
        format!("{prefix}-{suffix}")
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
            scratch_dir_env: None,
            scratch_size_limit: Some("40Gi".into()),
            node_selector,
            run_as_non_root: true,
            run_as_user: Some(1000),
            ttl_seconds_after_finished: 1800,
            active_deadline_secs: None,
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
                attempt: None,
                dispatch_generation: None,
            })
            .await
            .expect("409 Conflict must be treated as idempotent success");
        assert_eq!(
            receipt.execution_ref,
            "media-workers/stream-worker-jobabc-123-a1"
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

    #[tokio::test]
    async fn k8s_job_avoids_409_lockout_sets_scratch_env_and_hardened_pod_spec() {
        let truncated_job_id = format!("{}-{}", "a".repeat(39), "trailing");
        assert!(!k8s_job_name(&truncated_job_id, 2, None).contains("--a2"));
        assert!(k8s_job_name("job-xyz", 2, None).ends_with("-a2"));

        let exec = KubernetesJobExecutor::with_template(
            "https://kubernetes.default.svc",
            "media-workers",
            "ghcr.io/example/worker:v2",
            Some("tok".into()),
            Some("worker-sa".into()),
            KubernetesJobTemplate {
                run_as_non_root: true,
                ttl_seconds_after_finished: 1800,
                ..Default::default()
            },
            true,
        )
        .unwrap();

        let manifest = exec.build_job_manifest(&ComputeDispatchRequest {
            job_id: truncated_job_id,
            video_id: "vid_1".into(),
            storage_location: "s3".into(),
            tenant_id: None,
            attempt: Some(2),
            dispatch_generation: None,
        });
        assert!(manifest
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .is_some_and(|n| n.ends_with("-a2") && !n.contains("--a2")));
        assert_ne!(
            k8s_job_name("job-retry", 1, Some(2)),
            k8s_job_name("job-retry", 1, Some(1))
        );
        assert_eq!(
            manifest
                .pointer("/spec/activeDeadlineSeconds")
                .and_then(Value::as_u64),
            Some(3600)
        );
        assert_eq!(
            manifest
                .pointer("/spec/template/spec/securityContext/runAsUser")
                .and_then(Value::as_u64),
            Some(10001)
        );
        let envs = manifest
            .pointer("/spec/template/spec/containers/0/env")
            .and_then(Value::as_array)
            .unwrap();
        assert!(envs.iter().any(|e| {
            e["name"] == "STREAM_TRANSCODER__RAW_STAGING_DIR" && e["value"] == "/tmp/stream-scratch"
        }));
        assert!(envs
            .iter()
            .any(|e| e["name"] == "TMPDIR" && e["value"] == "/tmp/stream-scratch"));

        // Fail closed when SA bearer token file is missing and no static token is set.
        let missing = PathBuf::from("/nonexistent/stream/k8s/serviceaccount/token");
        let ca_missing = PathBuf::from("/nonexistent/stream/k8s/serviceaccount/ca.crt");
        let missing_src = KubernetesTokenSource {
            static_token: None,
            token_path: missing,
            ca_cert_path: ca_missing,
            custom_paths_configured: false,
            reload_ttl: DEFAULT_K8S_TOKEN_RELOAD_TTL,
            cached_token: Arc::new(RwLock::new(None)),
        };
        let err = missing_src
            .resolve_token()
            .await
            .expect_err("missing SA bearer token file must fail closed");
        assert!(matches!(err, CoreError::External(_)));
    }

    #[test]
    fn k8s_job_manifest_hardens_rootfs_and_sanitizes_labels() {
        let exec = KubernetesJobExecutor::with_template_options(
            "https://kubernetes.default.svc",
            "stream",
            "worker:v1",
            Some("tok".into()),
            None,
            KubernetesJobTemplate {
                scratch_mount_path: Some("/var/tmp/scratch".into()),
                scratch_dir_env: Some("/var/tmp/scratch".into()),
                ..Default::default()
            },
            true,
            true,
            None,
        )
        .unwrap();

        let long_id = format!("vid/{}-{}", "X".repeat(60), "tail");
        let manifest = exec.build_job_manifest(&ComputeDispatchRequest {
            job_id: "job:invalid/chars".repeat(5),
            video_id: long_id,
            storage_location: "s3".into(),
            tenant_id: None,
            attempt: Some(1),
            dispatch_generation: None,
        });

        assert_eq!(
            manifest
                .pointer("/spec/template/spec/containers/0/securityContext/readOnlyRootFilesystem")
                .and_then(Value::as_bool),
            Some(true)
        );
        assert_eq!(
            manifest
                .pointer("/spec/template/spec/containers/0/volumeMounts/0/mountPath")
                .and_then(Value::as_str),
            Some("/var/tmp/scratch")
        );
        assert_eq!(
            manifest
                .pointer("/spec/template/spec/containers/0/volumeMounts/1/mountPath")
                .and_then(Value::as_str),
            Some("/tmp")
        );
        assert_eq!(
            manifest
                .pointer("/spec/template/spec/automountServiceAccountToken")
                .and_then(Value::as_bool),
            Some(false)
        );
        for key in ["streamstudio.io/job-id", "streamstudio.io/video-id"] {
            let v = manifest
                .pointer(&format!("/metadata/labels/{}", key.replace('/', "~1")))
                .and_then(Value::as_str)
                .unwrap();
            assert!(!v.is_empty() && v.len() <= 63, "{key}={v}");
            assert!(
                v.chars().next().unwrap().is_ascii_alphanumeric(),
                "{key}={v}"
            );
            assert!(
                v.chars().last().unwrap().is_ascii_alphanumeric(),
                "{key}={v}"
            );
            assert!(
                v.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')),
                "{key}={v}"
            );
        }
    }
}
