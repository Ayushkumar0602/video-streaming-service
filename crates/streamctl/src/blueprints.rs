//! Offline-capable multi-infrastructure & on-demand observability blueprint generator.
//!
//! Keeps all vendor-specific deployment recipes and Prometheus/Grafana templates modular
//! so the core runtime binaries remain pure, container-first black boxes.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{json, Value};

use crate::error::{CliError, CliResult};

/// Rendered multi-file or single-file blueprint bundle.
#[derive(Debug, Clone, Serialize)]
pub struct GeneratedBlueprintBundle {
    pub target: String,
    pub sub_target: String,
    pub primary_filename: String,
    pub content: String,
    pub files: BTreeMap<String, String>,
    pub instructions: Vec<String>,
}

/// Options customizing offline blueprint generation.
#[derive(Debug, Clone)]
pub struct LocalBlueprintParams {
    pub api_image: String,
    pub worker_image: String,
    pub scrape_interval: String,
    pub api_target: String,
    pub worker_target: String,
    pub storage_provider: String,
    pub storage_id: String,
}

impl Default for LocalBlueprintParams {
    fn default() -> Self {
        Self {
            api_image: "ghcr.io/ayushkumar0602/video-streaming-service-control-plane:latest"
                .to_string(),
            worker_image: "ghcr.io/ayushkumar0602/video-streaming-service-worker:latest"
                .to_string(),
            scrape_interval: "15s".to_string(),
            api_target: "control-plane:9090".to_string(),
            worker_target: "worker:9091".to_string(),
            storage_provider: "s3".to_string(),
            storage_id: "prod-media".to_string(),
        }
    }
}

pub fn render_observability_bundle(
    sub_target: &str,
    params: &LocalBlueprintParams,
) -> CliResult<GeneratedBlueprintBundle> {
    let clean_target = sub_target.trim().to_ascii_lowercase();
    if clean_target != "compose" && clean_target != "k8s" {
        return Err(CliError::Validation(format!(
            "unsupported observability --target '{sub_target}' (expected 'compose' or 'k8s')"
        )));
    }

    let interval = if params.scrape_interval.trim().is_empty() {
        "15s"
    } else {
        params.scrape_interval.trim()
    };

    let prom_doc = json!({
        "global": {
            "scrape_interval": interval,
            "evaluation_interval": interval
        },
        "scrape_configs": [
            {
                "job_name": "stream-control-plane",
                "metrics_path": "/metrics",
                "static_configs": [{
                    "targets": [params.api_target.trim()],
                    "labels": { "role": "control-plane" }
                }]
            },
            {
                "job_name": "stream-workers",
                "metrics_path": "/metrics",
                "static_configs": [{
                    "targets": [params.worker_target.trim()],
                    "labels": { "role": "worker" }
                }]
            }
        ]
    });
    let prometheus_yml = format!(
        "# Set authorization.credentials via secret mount if STREAM_OBSERVABILITY__METRICS_AUTH_TOKEN is enabled.\n{}",
        serde_yaml::to_string(&prom_doc).map_err(|e| CliError::Validation(e.to_string()))?
    );

    let datasource_yaml = r#"apiVersion: 1
datasources:
  - name: Prometheus
    type: prometheus
    uid: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: false
"#
    .to_string();

    let dashboards_provider_yaml = r#"apiVersion: 1
providers:
  - name: StreamStudio
    orgId: 1
    folder: Stream Studio
    type: file
    disableDeletion: false
    updateIntervalSeconds: 30
    options:
      path: /var/lib/grafana/dashboards
"#
    .to_string();

    let dash_control_plane = build_control_plane_dashboard_json();
    let dash_workers = build_workers_pipeline_dashboard_json();

    let mut files = BTreeMap::new();
    files.insert("prometheus.yml".to_string(), prometheus_yml.clone());
    files.insert(
        "grafana/provisioning/datasources/prometheus.yaml".to_string(),
        datasource_yaml.clone(),
    );
    files.insert(
        "grafana/provisioning/dashboards/dashboards.yaml".to_string(),
        dashboards_provider_yaml.clone(),
    );
    files.insert(
        "grafana/dashboards/control-plane-abr-delivery.json".to_string(),
        dash_control_plane.clone(),
    );
    files.insert(
        "grafana/dashboards/workers-uploads-deletion-cost.json".to_string(),
        dash_workers.clone(),
    );

    if clean_target == "compose" {
        let compose_doc = json!({
            "services": {
                "prometheus": {
                    "image": "prom/prometheus:v2.55.1",
                    "container_name": "stream-prometheus",
                    "command": [
                        "--config.file=/etc/prometheus/prometheus.yml",
                        "--storage.tsdb.retention.time=15d"
                    ],
                    "ports": ["127.0.0.1:9095:9090"],
                    "volumes": [
                        "./prometheus.yml:/etc/prometheus/prometheus.yml:ro",
                        "prometheus_data:/prometheus"
                    ],
                    "networks": ["stream-net"],
                    "restart": "unless-stopped"
                },
                "grafana": {
                    "image": "grafana/grafana:11.3.0",
                    "container_name": "stream-grafana",
                    "environment": {
                        "GF_SECURITY_ADMIN_USER": "${GRAFANA_ADMIN_USER:-admin}",
                        "GF_SECURITY_ADMIN_PASSWORD": "${GRAFANA_ADMIN_PASSWORD}",
                        "GF_USERS_ALLOW_SIGN_UP": "false",
                        "GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH": "/var/lib/grafana/dashboards/control-plane-abr-delivery.json"
                    },
                    "ports": ["127.0.0.1:3000:3000"],
                    "volumes": [
                        "./grafana/provisioning:/etc/grafana/provisioning:ro",
                        "./grafana/dashboards:/var/lib/grafana/dashboards:ro",
                        "grafana_data:/var/lib/grafana"
                    ],
                    "depends_on": ["prometheus"],
                    "networks": ["stream-net"],
                    "restart": "unless-stopped"
                }
            },
            "volumes": {
                "prometheus_data": {},
                "grafana_data": {}
            },
            "networks": {
                "stream-net": { "external": true }
            }
        });
        let compose_yaml =
            serde_yaml::to_string(&compose_doc).map_err(|e| CliError::Validation(e.to_string()))?;
        files.insert(
            "docker-compose.observability.yml".to_string(),
            compose_yaml.clone(),
        );
        Ok(GeneratedBlueprintBundle {
            target: "observability".to_string(),
            sub_target: "compose".to_string(),
            primary_filename: "docker-compose.observability.yml".to_string(),
            content: compose_yaml,
            files,
            instructions: vec![
                "Write the bundle with `streamctl blueprint observability --target compose --out-dir ./observability`.".to_string(),
                "Enable worker metrics by setting STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR=0.0.0.0:9091 on worker containers.".to_string(),
                "Start Grafana + Prometheus on demand with `docker compose -f ./observability/docker-compose.observability.yml up -d`.".to_string(),
            ],
        })
    } else {
        let k8s_yaml = render_k8s_observability_yaml(
            &prometheus_yml,
            &datasource_yaml,
            &dashboards_provider_yaml,
            &dash_control_plane,
            &dash_workers,
        )?;
        files.insert("k8s-observability.yaml".to_string(), k8s_yaml.clone());
        Ok(GeneratedBlueprintBundle {
            target: "observability".to_string(),
            sub_target: "k8s".to_string(),
            primary_filename: "k8s-observability.yaml".to_string(),
            content: k8s_yaml,
            files,
            instructions: vec![
                "Apply ServiceMonitor, Prometheus ConfigMap, and Grafana dashboard ConfigMaps cleanly with `kubectl apply -f k8s-observability.yaml`.".to_string(),
                "Ensure control-plane pods expose port `admin` (9090) and worker pods set STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR=0.0.0.0:9091.".to_string(),
            ],
        })
    }
}

pub fn validate_blueprint_storage_id(raw: &str) -> CliResult<String> {
    let id = raw.trim();
    if id.is_empty()
        || id.len() > 64
        || id == "."
        || id == ".."
        || id.contains("..")
        || id.contains('/')
        || id.contains('\\')
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(CliError::Validation(format!(
            "invalid blueprint storage --id '{raw}': must match ^[A-Za-z0-9._-]{{1,64}}$ without path traversal"
        )));
    }
    Ok(id.to_string())
}

fn validate_blueprint_image(label: &str, raw: &str) -> CliResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || c == '#')
    {
        return Err(CliError::Validation(format!(
            "invalid {label} container image reference"
        )));
    }
    Ok(trimmed.to_string())
}

pub fn render_storage_profile_blueprint(
    params: &LocalBlueprintParams,
) -> CliResult<GeneratedBlueprintBundle> {
    let provider = params.storage_provider.trim().to_ascii_lowercase();
    let id_raw = if params.storage_id.trim().is_empty() {
        "prod-media"
    } else {
        params.storage_id.trim()
    };
    let id = validate_blueprint_storage_id(id_raw)?;
    let (region, endpoint, normalized_provider) = match provider.as_str() {
        "s3" => ("us-east-1", None, "s3"),
        "r2" => (
            "auto",
            Some("https://${STREAM_R2_ACCOUNT_ID}.r2.cloudflarestorage.com"),
            "r2",
        ),
        "minio" => (
            "us-east-1",
            Some("http://minio.storage.svc.cluster.local:9000"),
            "s3",
        ),
        "gcs" => ("us-central1", Some("https://storage.googleapis.com"), "gcs"),
        "azblob" => (
            "eastus",
            Some("https://${STREAM_AZURE_STORAGE_ACCOUNT}.blob.core.windows.net"),
            "azblob",
        ),
        "local" => ("local", None, "local"),
        other => {
            return Err(CliError::Validation(format!(
                "unsupported storage_provider '{other}': expected one of s3, r2, minio, gcs, azblob, local"
            )));
        }
    };

    let mut spec = serde_json::Map::new();
    spec.insert("id".to_string(), json!(id));
    spec.insert("provider".to_string(), json!(normalized_provider));
    spec.insert("bucket".to_string(), json!("${STREAM_STORAGE_BUCKET}"));
    spec.insert("region".to_string(), json!(region));
    if let Some(ep) = endpoint {
        spec.insert("endpoint".to_string(), json!(ep));
    }
    spec.insert(
        "public_base_url".to_string(),
        json!("https://${STREAM_CDN_MEDIA_HOST}"),
    );
    spec.insert("upload_mode".to_string(), json!("direct_presigned"));
    spec.insert("edge_delivery".to_string(), json!("presigned"));
    spec.insert("delete_raw_after_ready".to_string(), json!(true));
    spec.insert("is_default_upload".to_string(), json!(true));
    spec.insert("enabled".to_string(), json!(true));
    spec.insert(
        "access_key_id".to_string(),
        json!("${STREAM_STORAGE_ACCESS_KEY_ID}"),
    );
    spec.insert(
        "secret_access_key".to_string(),
        json!("${STREAM_STORAGE_SECRET_ACCESS_KEY}"),
    );
    spec.insert(
        "secret_ref".to_string(),
        json!(format!("secret://profile/{id}")),
    );

    let doc = json!({
        "api_version": "streamstudio.io/v1alpha1",
        "kind": "StorageProfile",
        "metadata": {
            "name": id,
            "environment": "production"
        },
        "spec": Value::Object(spec)
    });
    let content = serde_yaml::to_string(&doc).map_err(|e| CliError::Validation(e.to_string()))?;

    let mut files = BTreeMap::new();
    files.insert(format!("{id}-storage-profile.yaml"), content.clone());
    Ok(GeneratedBlueprintBundle {
        target: "storage-profile".to_string(),
        sub_target: normalized_provider.to_string(),
        primary_filename: format!("{id}-storage-profile.yaml"),
        content,
        files,
        instructions: vec![
            "Populate bucket and `STREAM_*` credential env vars, then run `streamctl apply -f <file>`."
                .to_string(),
            "Run `streamctl storage test <id>` and `streamctl storage verify-playback <id> --origin https://player.example.com` before going live.".to_string(),
        ],
    })
}

pub fn render_multi_infra_blueprint(
    target: &str,
    params: &LocalBlueprintParams,
) -> CliResult<GeneratedBlueprintBundle> {
    let clean = target.trim().to_ascii_lowercase();
    let mut files = BTreeMap::new();
    let (filename, content, instructions) = match clean.as_str() {
        "ec2-ecs" => {
            let api_image = validate_blueprint_image("api_image", &params.api_image)?;
            let worker_image = validate_blueprint_image("worker_image", &params.worker_image)?;
            let doc = json!({
                "api_version": "streamstudio.io/v1alpha1",
                "kind": "DispatchPolicy",
                "metadata": {
                    "name": "ec2-ecs-fargate",
                    "environment": "production"
                },
                "spec": {
                    "topology": "ecs",
                    "worker_executor": "ecs_task",
                    "accel": "cpu",
                    "max_concurrent_jobs": 8,
                    "ecs_cluster": "${STREAM_ECS_CLUSTER_NAME}",
                    "ecs_task_definition": "${STREAM_ECS_WORKER_TASK_DEF}",
                    "ecs_launch_type": "FARGATE",
                    "ecs_subnets": ["${STREAM_ECS_SUBNET_A}", "${STREAM_ECS_SUBNET_B}"],
                    "ecs_security_groups": ["${STREAM_ECS_SECURITY_GROUP}"],
                    "ecs_assign_public_ip": false,
                    "ecs_task_cpu": "2048",
                    "ecs_task_memory": "4096",
                    "worker_image": worker_image
                }
            });
            let yaml =
                serde_yaml::to_string(&doc).map_err(|e| CliError::Validation(e.to_string()))?;
            let yaml_body = yaml.strip_prefix("---\n").unwrap_or(&yaml);
            let text = format!(
                "# EC2 Control Plane + AWS ECS Fargate Ephemeral Workers\n\
                 # 1) Run stream-control-plane (or stream-server --mode api) on EC2:\n\
                 #    docker run -d --name stream-cp -p 8080:8080 -p 127.0.0.1:9090:9090 \\\n\
                 #      -e STREAM_SERVER__MODE=api \\\n\
                 #      -e STREAM_DATABASE__URL=\"${{STREAM_DATABASE_URL}}\" \\\n\
                 #      -e STREAM_MASTER_KEY=\"${{STREAM_MASTER_KEY}}\" \\\n\
                 #      -e STREAM_SECURITY__ADMIN_LISTEN_ADDR=0.0.0.0:9090 \\\n\
                 #      -e STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN=false \\\n\
                 #      -e STREAM_SECURITY__HARDENED=true \\\n\
                 #      -e STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL=true \\\n\
                 #      -e STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN=\"${{STREAM_ADMIN_BOOTSTRAP_TOKEN}}\" \\\n\
                 #      {api_image}\n\
                 ---\n\
                 {yaml_body}"
            );
            (
                "ec2-ecs-dispatch.yaml".to_string(),
                text,
                vec![
                    "Start the control-plane on EC2 with `STREAM_ECS_*` vars populated, then apply DispatchPolicy via `streamctl apply -f ec2-ecs-dispatch.yaml`.".to_string(),
                    "Ensure the ECS worker container entrypoint (`worker` image or `stream-server`) accepts the per-job `containerOverrides` command `[\"--mode\", \"worker-once\", \"--job-id\", \"<job_id>\"]` plus `STREAM_VIDEO_ID` / `STREAM_STORAGE_LOCATION` injected by EcsTaskExecutor, and carries `STREAM_MASTER_KEY` + `STREAM_DATABASE__URL` (`?sslmode=require`) or `STREAM_CONTROL_PLANE_URL` + `STREAM_WORKER_CONTROL_TOKEN`.".to_string(),
                ],
            )
        }
        "eks-multi-cluster" => {
            let api_image = validate_blueprint_image("api_image", &params.api_image)?;
            let dispatch_crd = json!({
                "api_version": "streamstudio.io/v1alpha1",
                "kind": "DispatchPolicy",
                "metadata": {
                    "name": "eks-multi-cluster",
                    "environment": "production"
                },
                "spec": {
                    "topology": "eks",
                    "worker_executor": "kubernetes_job",
                    "accel": "cpu",
                    "max_concurrent_jobs": 16,
                    "k8s_namespace": "stream",
                    "worker_image": params.worker_image,
                }
            });
            let dispatch_yaml = serde_yaml::to_string(&dispatch_crd)
                .map_err(|e| CliError::Validation(e.to_string()))?;
            files.insert("eks-multi-cluster-dispatch.yaml".to_string(), dispatch_yaml);

            let pod_security = json!({
                "runAsNonRoot": true,
                "runAsUser": 10001,
                "runAsGroup": 10001,
                "fsGroup": 10001,
                "seccompProfile": { "type": "RuntimeDefault" }
            });
            let container_security = json!({
                "readOnlyRootFilesystem": true,
                "allowPrivilegeEscalation": false,
                "capabilities": { "drop": ["ALL"] }
            });
            let k8s_docs = [
                json!({
                    "apiVersion": "v1",
                    "kind": "ServiceAccount",
                    "metadata": {
                        "name": "stream-control-plane",
                        "namespace": "stream",
                        "labels": { "app.kubernetes.io/part-of": "stream-studio" }
                    }
                }),
                json!({
                    "apiVersion": "rbac.authorization.k8s.io/v1",
                    "kind": "Role",
                    "metadata": {
                        "name": "stream-control-plane-job-dispatcher",
                        "namespace": "stream",
                        "labels": { "app.kubernetes.io/part-of": "stream-studio" }
                    },
                    "rules": [
                        {
                            "apiGroups": ["batch"],
                            "resources": ["jobs"],
                            "verbs": ["get", "list", "watch", "create", "delete"]
                        },
                        {
                            "apiGroups": [""],
                            "resources": ["pods"],
                            "verbs": ["get", "list", "watch"]
                        }
                    ]
                }),
                json!({
                    "apiVersion": "rbac.authorization.k8s.io/v1",
                    "kind": "RoleBinding",
                    "metadata": {
                        "name": "stream-control-plane-job-dispatcher",
                        "namespace": "stream",
                        "labels": { "app.kubernetes.io/part-of": "stream-studio" }
                    },
                    "subjects": [{
                        "kind": "ServiceAccount",
                        "name": "stream-control-plane",
                        "namespace": "stream"
                    }],
                    "roleRef": {
                        "apiGroup": "rbac.authorization.k8s.io",
                        "kind": "Role",
                        "name": "stream-control-plane-job-dispatcher"
                    }
                }),
                json!({
                    "apiVersion": "v1",
                    "kind": "ConfigMap",
                    "metadata": {
                        "name": "stream-config",
                        "namespace": "stream",
                        "labels": { "app.kubernetes.io/part-of": "stream-studio" }
                    },
                    "data": {
                        "stream.toml": "[server]\nhost = \"0.0.0.0\"\nport = 8080\n\n[security]\nhardened = true\npublic_expose_admin = false\nadmin_listen_addr = \"0.0.0.0:9090\"\n"
                    }
                }),
                json!({
                    "apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "metadata": {
                        "name": "stream-control-plane",
                        "namespace": "stream",
                        "labels": {
                            "app": "stream-control-plane",
                            "app.kubernetes.io/part-of": "stream-studio"
                        }
                    },
                    "spec": {
                        "replicas": 2,
                        "selector": { "matchLabels": { "app": "stream-control-plane" } },
                        "template": {
                            "metadata": {
                                "labels": {
                                    "app": "stream-control-plane",
                                    "app.kubernetes.io/part-of": "stream-studio"
                                }
                            },
                            "spec": {
                                "serviceAccountName": "stream-control-plane",
                                "securityContext": pod_security,
                                "containers": [{
                                    "name": "control-plane",
                                    "image": api_image,
                                    "args": ["--config", "/etc/stream/stream.toml"],
                                    "ports": [
                                        { "name": "http", "containerPort": 8080 },
                                        { "name": "admin", "containerPort": 9090 }
                                    ],
                                    "securityContext": container_security,
                                    "resources": {
                                        "requests": { "cpu": "250m", "memory": "512Mi" },
                                        "limits": { "cpu": "1000m", "memory": "1Gi" }
                                    },
                                    "readinessProbe": {
                                        "httpGet": { "path": "/healthz/ready", "port": "http" },
                                        "initialDelaySeconds": 5,
                                        "periodSeconds": 10
                                    },
                                    "livenessProbe": {
                                        "httpGet": { "path": "/healthz/live", "port": "http" },
                                        "initialDelaySeconds": 10,
                                        "periodSeconds": 15
                                    },
                                    "volumeMounts": [
                                        {
                                            "name": "config",
                                            "mountPath": "/etc/stream",
                                            "readOnly": true
                                        },
                                        {
                                            "name": "tmp",
                                            "mountPath": "/tmp"
                                        }
                                    ],
                                    "env": [
                                        { "name": "STREAM_SERVER__MODE", "value": "api" },
                                        { "name": "STREAM_SECURITY__ADMIN_LISTEN_ADDR", "value": "0.0.0.0:9090" },
                                        { "name": "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN", "value": "false" },
                                        { "name": "STREAM_SECURITY__HARDENED", "value": "true" },
                                        { "name": "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL", "value": "true" },
                                        { "name": "STREAM_MASTER_KEY", "valueFrom": { "secretKeyRef": { "name": "stream-secrets", "key": "master-key" } } },
                                        { "name": "STREAM_DATABASE__URL", "valueFrom": { "secretKeyRef": { "name": "stream-secrets", "key": "database-url" } } },
                                        { "name": "STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN", "valueFrom": { "secretKeyRef": { "name": "stream-secrets", "key": "admin-bootstrap-token" } } }
                                    ]
                                }],
                                "volumes": [
                                    {
                                        "name": "config",
                                        "configMap": { "name": "stream-config" }
                                    },
                                    {
                                        "name": "tmp",
                                        "emptyDir": { "sizeLimit": "64Mi" }
                                    }
                                ]
                            }
                        }
                    }
                }),
                json!({
                    "apiVersion": "v1",
                    "kind": "Service",
                    "metadata": {
                        "name": "stream-control-plane",
                        "namespace": "stream",
                        "labels": {
                            "app": "stream-control-plane",
                            "app.kubernetes.io/part-of": "stream-studio"
                        }
                    },
                    "spec": {
                        "selector": { "app": "stream-control-plane" },
                        "ports": [
                            { "name": "http", "port": 8080, "targetPort": "http" },
                            { "name": "admin", "port": 9090, "targetPort": "admin" }
                        ]
                    }
                }),
            ];
            let mut k8s_yaml = String::new();
            for (idx, doc) in k8s_docs.iter().enumerate() {
                if idx > 0 {
                    k8s_yaml.push_str("---\n");
                }
                let rendered =
                    serde_yaml::to_string(doc).map_err(|e| CliError::Validation(e.to_string()))?;
                k8s_yaml.push_str(&rendered);
            }
            (
                "eks-multi-cluster.yaml".to_string(),
                k8s_yaml,
                vec![
                    "Deploy control-plane pods (`kubectl apply -f eks-multi-cluster.yaml`) and separately apply the DispatchPolicy (`streamctl apply -f eks-multi-cluster-dispatch.yaml`).".to_string(),
                    "Pair with `streamctl blueprint observability --target k8s` for Prometheus + Grafana monitoring.".to_string(),
                ],
            )
        }
        "ec2-lambda-http" => {
            let doc = json!({
                "api_version": "streamstudio.io/v1alpha1",
                "kind": "DispatchPolicy",
                "metadata": {
                    "name": "ec2-serverless-http",
                    "environment": "production"
                },
                "spec": {
                    "topology": "remote_worker",
                    "worker_executor": "external_webhook",
                    "accel": "cpu",
                    "max_concurrent_jobs": 25,
                    "webhook_url": "https://${STREAM_WORKER_HTTP_HOST}/invoke",
                    "webhook_envelope_mode": "signed_stateless",
                    "worker_image": params.worker_image.trim()
                }
            });
            let yaml =
                serde_yaml::to_string(&doc).map_err(|e| CliError::Validation(e.to_string()))?;
            let text = format!(
                "# Control Plane (stream-control-plane) + Serverless HTTP Worker (stream-server --mode worker-http)\n\
                 # Works identically across AWS Lambda Web Adapter, GCP Cloud Run, Knative, or remote VM workers.\n\
                 # Worker entrypoint args: [\"--config\", \"/etc/stream/stream.toml\", \"--mode\", \"worker-http\"]\n\
                 # Required worker env: STREAM_SERVER__HOST=0.0.0.0, STREAM_SERVER__PORT=8081, STREAM_MASTER_KEY, STREAM_DISPATCH_WEBHOOK_SECRET, STREAM_DATABASE__URL\n\
                 {yaml}"
            );
            (
                "ec2-lambda-http.yaml".to_string(),
                text,
                vec![
                    "Deploy `stream-server --mode worker-http` to AWS Lambda Web Adapter, Cloud Run, or Knative.".to_string(),
                    "Apply the `external_webhook` DispatchPolicy so the control-plane signs `SignedExecutionEnvelope` payloads with HMAC/job_token.".to_string(),
                ],
            )
        }
        "ec2-compose" => {
            let api_image = validate_blueprint_image("api_image", &params.api_image)?;
            let worker_image = validate_blueprint_image("worker_image", &params.worker_image)?;
            let doc = json!({
                "services": {
                    "postgres": {
                        "image": "postgres:16-alpine@sha256:a0aa83bb6b608d6d3471e79745b6be0fd25f09d1ae6a2ad87bb4b0074816ffbf",
                        "command": [
                            "postgres",
                            "-c", "ssl=on",
                            "-c", "ssl_cert_file=/etc/postgres-ssl/server.crt",
                            "-c", "ssl_key_file=/etc/postgres-ssl/server.key"
                        ],
                        "read_only": true,
                        "cap_drop": ["ALL"],
                        "cap_add": ["CHOWN", "DAC_OVERRIDE", "FOWNER", "SETGID", "SETUID"],
                        "security_opt": ["no-new-privileges:true"],
                        "pids_limit": 256,
                        "mem_limit": "1g",
                        "cpus": 1.0,
                        "tmpfs": [
                            "/tmp:rw,noexec,nosuid,nodev,size=64m",
                            "/var/run/postgresql:rw,noexec,nosuid,nodev,size=16m"
                        ],
                        "environment": {
                            "POSTGRES_USER": "stream",
                            "POSTGRES_PASSWORD": "${STREAM_DB_PASSWORD:?set STREAM_DB_PASSWORD}",
                            "POSTGRES_DB": "stream"
                        },
                        "healthcheck": {
                            "test": ["CMD-SHELL", "pg_isready -U stream -d stream"],
                            "interval": "5s",
                            "timeout": "5s",
                            "retries": 10
                        },
                        "volumes": [
                            "pg_data:/var/lib/postgresql/data",
                            "./certs:/etc/postgres-ssl:ro"
                        ],
                        "networks": ["stream-net"],
                        "restart": "unless-stopped"
                    },
                    "control-plane": {
                        "image": api_image,
                        "command": ["--config", "/etc/stream/stream.toml"],
                        "read_only": true,
                        "cap_drop": ["ALL"],
                        "security_opt": ["no-new-privileges:true"],
                        "pids_limit": 256,
                        "mem_limit": "1g",
                        "cpus": 1.0,
                        "tmpfs": ["/tmp:rw,noexec,nosuid,nodev,size=64m,mode=0700,uid=10001,gid=10001"],
                        "ports": ["8080:8080", "127.0.0.1:9090:9090"],
                        "environment": {
                            "STREAM_SERVER__MODE": "api",
                            "STREAM_SERVER__PORT": "8080",
                            "STREAM_SERVER__CORS_ALLOWED_ORIGINS": "${STREAM_CORS_ALLOWED_ORIGINS:?set STREAM_CORS_ALLOWED_ORIGINS}",
                            "STREAM_SERVER__RATE_LIMIT_RPS": "${STREAM_RATE_LIMIT_RPS:-60}",
                            "STREAM_DATABASE__URL": "${STREAM_DATABASE_URL:-postgres://stream:${STREAM_DB_PASSWORD}@postgres:5432/stream?sslmode=require}",
                            "STREAM_MASTER_KEY": "${STREAM_MASTER_KEY:-}",
                            "STREAM_KMS__PROVIDER": "${STREAM_KMS__PROVIDER:-local}",
                            "STREAM_AUTH__MODE": "${STREAM_AUTH__MODE:-jwt}",
                            "STREAM_AUTH__ALLOW_PUBLIC_STREAMS": "${STREAM_AUTH__ALLOW_PUBLIC_STREAMS:-false}",
                            "STREAM_AUTH__JWT_HS256_SECRET": "${STREAM_AUTH__JWT_HS256_SECRET:?set STREAM_AUTH__JWT_HS256_SECRET}",
                            "STREAM_AUTH__PLAYBACK_SIGNING_SECRET": "${STREAM_AUTH__PLAYBACK_SIGNING_SECRET:?set STREAM_AUTH__PLAYBACK_SIGNING_SECRET}",
                            "STREAM_WORKER_CONTROL_TOKEN": "${STREAM_WORKER_CONTROL_TOKEN:?set STREAM_WORKER_CONTROL_TOKEN}",
                            "STREAM_SECURITY__ADMIN_LISTEN_ADDR": "0.0.0.0:9090",
                            "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN": "false",
                            "STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN": "${STREAM_ADMIN_BOOTSTRAP_TOKEN:?set STREAM_ADMIN_BOOTSTRAP_TOKEN}",
                            "STREAM_SECURITY__HARDENED": "true",
                            "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL": "true"
                        },
                        "healthcheck": {
                            "test": ["CMD", "stream-control-plane", "--healthcheck"],
                            "interval": "15s",
                            "timeout": "5s",
                            "retries": 5
                        },
                        "depends_on": {
                            "postgres": { "condition": "service_healthy" }
                        },
                        "networks": ["stream-net"],
                        "restart": "unless-stopped"
                    },
                    "worker": {
                        "image": worker_image,
                        "command": ["--config", "/etc/stream/stream.toml", "--mode", "worker"],
                        "read_only": true,
                        "cap_drop": ["ALL"],
                        "security_opt": ["no-new-privileges:true"],
                        "pids_limit": 512,
                        "mem_limit": "4g",
                        "cpus": 2.0,
                        "tmpfs": ["/tmp:rw,noexec,nosuid,nodev,size=128m,mode=0700,uid=10001,gid=10001"],
                        "environment": {
                            "STREAM_SERVER__MODE": "worker",
                            "STREAM_CONTROL_PLANE_URL": "http://control-plane:8080",
                            "STREAM_WORKER_CONTROL_TOKEN": "${STREAM_WORKER_CONTROL_TOKEN:?set STREAM_WORKER_CONTROL_TOKEN}",
                            "STREAM_TRANSCODER__ACCEL": "cpu",
                            "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS": "1",
                            "STREAM_TRANSCODER__RAW_STAGING_DIR": "/data/tmp",
                            "STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR": "0.0.0.0:9091"
                        },
                        "volumes": ["worker_tmp:/data/tmp"],
                        "depends_on": {
                            "control-plane": { "condition": "service_healthy" }
                        },
                        "networks": ["stream-net"],
                        "restart": "unless-stopped"
                    }
                },
                "volumes": {
                    "pg_data": {},
                    "worker_tmp": {}
                },
                "networks": {
                    "stream-net": { "name": "stream-net" }
                }
            });
            let text =
                serde_yaml::to_string(&doc).map_err(|e| CliError::Validation(e.to_string()))?;
            (
                "docker-compose.ec2.yml".to_string(),
                text,
                vec![
                    "Provision TLS certs matching postgres TLS (`mkdir -p certs && openssl req -x509 -nodes -newkey rsa:2048 -keyout certs/server.key -out certs/server.crt -days 365 -subj '/CN=postgres' && chmod 600 certs/server.key && chown 70:70 certs/server.key`) before `docker compose -f docker-compose.ec2.yml up -d`.".to_string(),
                    "Or point `STREAM_DATABASE_URL` at managed PostgreSQL/RDS with `?sslmode=require`."
                        .to_string(),
                    "Add on-demand Prometheus & Grafana anytime via `streamctl blueprint observability --target compose --out-dir ./observability`.".to_string(),
                ],
            )
        }
        other => {
            return Err(CliError::Validation(format!(
                "unsupported local blueprint target '{other}'"
            )));
        }
    };

    files.insert(filename.clone(), content.clone());
    Ok(GeneratedBlueprintBundle {
        target: clean,
        sub_target: "manifest".to_string(),
        primary_filename: filename,
        content,
        files,
        instructions,
    })
}

fn render_k8s_observability_yaml(
    prometheus_yml: &str,
    datasource_yaml: &str,
    dashboards_provider_yaml: &str,
    dash_cp: &str,
    dash_workers: &str,
) -> CliResult<String> {
    let docs: Vec<Value> = vec![
        json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": { "name": "stream-prometheus-config", "namespace": "stream" },
            "data": { "prometheus.yml": prometheus_yml }
        }),
        json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": { "name": "stream-grafana-provisioning", "namespace": "stream" },
            "data": {
                "prometheus-datasource.yaml": datasource_yaml,
                "dashboards.yaml": dashboards_provider_yaml
            }
        }),
        json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": { "name": "stream-grafana-dashboards", "namespace": "stream" },
            "data": {
                "control-plane-abr-delivery.json": dash_cp,
                "workers-uploads-deletion-cost.json": dash_workers
            }
        }),
        json!({
            "apiVersion": "monitoring.coreos.com/v1",
            "kind": "ServiceMonitor",
            "metadata": { "name": "stream-studio", "namespace": "stream" },
            "spec": {
                "selector": { "matchLabels": { "app.kubernetes.io/part-of": "stream-studio" } },
                "endpoints": [
                    { "port": "admin", "path": "/metrics", "interval": "15s" },
                    { "port": "worker-metrics", "path": "/metrics", "interval": "15s" }
                ]
            }
        }),
    ];

    let mut out = String::new();
    for (idx, doc) in docs.iter().enumerate() {
        if idx > 0 {
            out.push_str("---\n");
        }
        let rendered =
            serde_yaml::to_string(doc).map_err(|e| CliError::Validation(e.to_string()))?;
        out.push_str(&rendered);
    }
    Ok(out)
}

fn dashboard_panel(
    id: u32,
    title: &str,
    panel_type: &str,
    expr: &str,
    legend: &str,
    grid: [u32; 4],
    unit: &str,
) -> Value {
    let [x, y, w, h] = grid;
    json!({
        "id": id,
        "type": panel_type,
        "title": title,
        "datasource": { "type": "prometheus", "uid": "prometheus" },
        "gridPos": { "x": x, "y": y, "w": w, "h": h },
        "fieldConfig": {
            "defaults": {
                "unit": unit
            }
        },
        "targets": [
            {
                "refId": "A",
                "expr": expr,
                "legendFormat": legend
            }
        ]
    })
}

fn build_control_plane_dashboard_json() -> String {
    let dashboard = json!({
        "uid": "stream-control-plane-abr",
        "title": "Stream Studio — Control Plane, Uploads & ABR Delivery",
        "tags": ["stream-studio", "control-plane", "abr"],
        "schemaVersion": 39,
        "version": 1,
        "refresh": "15s",
        "time": { "from": "now-1h", "to": "now" },
        "panels": [
            dashboard_panel(
                1,
                "HTTP Request Rate by Route & Status",
                "timeseries",
                "sum by (route, status) (rate(http_requests_total[1m]))",
                "{{route}} {{status}}",
                [0, 0, 12, 8], "reqps"
            ),
            dashboard_panel(
                2,
                "HTTP Request Latency P95 (s)",
                "timeseries",
                "histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket[5m])))",
                "p95",
                [12, 0, 12, 8], "s"
            ),
            dashboard_panel(
                3,
                "Manifest & Ready Cache Hits vs Misses",
                "timeseries",
                "sum by (cache, result) (rate(stream_cache_hits_total[1m]))",
                "{{cache}} ({{result}})",
                [0, 8, 8, 7], "ops"
            ),
            dashboard_panel(
                4,
                "Cold Manifest Singleflight Coalesced Requests",
                "stat",
                "rate(stream_manifest_singleflight_coalesced_total[5m])",
                "coalesced/s",
                [8, 8, 8, 7], "ops"
            ),
            dashboard_panel(
                5,
                "Rate Limit Rejections / s",
                "timeseries",
                "sum by (scope) (rate(rate_limit_rejected_total[1m]))",
                "{{scope}}",
                [16, 8, 8, 7], "reqps"
            ),
            dashboard_panel(
                6,
                "Upload Throughput by Strategy (bytes/s)",
                "timeseries",
                "sum by (method) (rate(uploads_bytes_total[1m]))",
                "{{method}}",
                [0, 15, 12, 7], "Bps"
            ),
            dashboard_panel(
                7,
                "48h Upload Resumptions & Saved Bytes",
                "timeseries",
                "stream_upload_resumed_bytes_saved_total",
                "bytes saved",
                [12, 15, 12, 7], "bytes"
            )
        ]
    });
    serde_json::to_string_pretty(&dashboard).unwrap_or_else(|_| "{}".to_string())
}

fn build_workers_pipeline_dashboard_json() -> String {
    let dashboard = json!({
        "uid": "stream-workers-deletion-cost",
        "title": "Stream Studio — Workers, Queue, Deletions & Cost",
        "tags": ["stream-studio", "worker", "cost"],
        "schemaVersion": 39,
        "version": 1,
        "refresh": "15s",
        "time": { "from": "now-1h", "to": "now" },
        "panels": [
            dashboard_panel(
                1,
                "Active Worker Jobs",
                "stat",
                "sum(stream_worker_jobs_active)",
                "active jobs",
                [0, 0, 6, 6], "short"
            ),
            dashboard_panel(
                2,
                "Worker Staging Disk Pressure",
                "stat",
                "max(stream_worker_staging_pressure)",
                "pressure",
                [6, 0, 6, 6], "short"
            ),
            dashboard_panel(
                3,
                "Staging Disk Deferrals",
                "timeseries",
                "sum(rate(stream_worker_disk_deferrals_total[5m]))",
                "deferrals/s",
                [12, 0, 12, 6], "ops"
            ),
            dashboard_panel(
                4,
                "Transcode Jobs by Status & Encoder",
                "timeseries",
                "sum by (status, encoder) (rate(transcode_jobs_total[5m]))",
                "{{status}} ({{encoder}})",
                [0, 6, 12, 8], "ops"
            ),
            dashboard_panel(
                5,
                "Transcode Duration P95 & Queue Wait P95 (s)",
                "timeseries",
                "histogram_quantile(0.95, sum by (le, encoder) (rate(transcode_duration_seconds_bucket[15m])))",
                "{{encoder}} p95",
                [12, 6, 12, 8], "s"
            ),
            dashboard_panel(
                6,
                "Storage Bytes Reclaimed by Deletion Subservice",
                "stat",
                "sum(stream_deleted_bytes_reclaimed_total)",
                "reclaimed",
                [0, 14, 8, 7], "bytes"
            ),
            dashboard_panel(
                7,
                "Deletion Jobs Completed vs Failed",
                "timeseries",
                "sum by (outcome) (rate(stream_deletion_jobs_total[5m]))",
                "{{outcome}}",
                [8, 14, 8, 7], "ops"
            ),
            dashboard_panel(
                8,
                "Expired 48h Incomplete Uploads Reaped",
                "timeseries",
                "sum(rate(stream_expired_uploads_reaped_total[5m]))",
                "reaped/s",
                [16, 14, 8, 7], "ops"
            )
        ]
    });
    serde_json::to_string_pretty(&dashboard).unwrap_or_else(|_| "{}".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blueprints_emit_valid_applyable_k8s_yaml() {
        let params = LocalBlueprintParams {
            worker_image: "ghcr.io/example/worker:latest\n  malicious: true".to_string(),
            ..LocalBlueprintParams::default()
        };
        let bundle = render_multi_infra_blueprint("eks-multi-cluster", &params).unwrap();

        // Separate CRD file from applyable Kubernetes manifests.
        assert!(bundle.files.contains_key("eks-multi-cluster-dispatch.yaml"));
        assert!(bundle.files.contains_key("eks-multi-cluster.yaml"));
        assert!(!bundle.content.contains("kind: DispatchPolicy"));
        assert!(bundle.content.contains("kind: ConfigMap"));
        assert!(bundle.content.contains("kind: Deployment"));
        assert!(bundle.content.contains("kind: Service"));
        assert!(bundle.content.contains("mountPath: /etc/stream"));
        assert!(bundle.content.contains("livenessProbe:"));
        assert!(bundle.content.contains("readinessProbe:"));
        assert!(bundle.content.contains("runAsUser: 10001"));
        assert!(bundle.content.contains("readOnlyRootFilesystem: true"));
        assert!(bundle.content.contains("mountPath: /tmp"));
        assert!(bundle
            .content
            .contains("app.kubernetes.io/part-of: stream-studio"));
        assert!(bundle.content.contains("kind: Role"));
        assert!(bundle
            .content
            .contains("serviceAccountName: stream-control-plane"));

        let ec2_compose =
            render_multi_infra_blueprint("ec2-compose", &LocalBlueprintParams::default()).unwrap();
        assert!(ec2_compose.content.contains("ssl=on"));
        assert!(ec2_compose.content.contains("sslmode=require"));
        assert!(ec2_compose.content.contains("read_only: true"));
        assert!(ec2_compose.content.contains("no-new-privileges:true"));
        assert!(ec2_compose
            .content
            .contains("STREAM_TRANSCODER__RAW_STAGING_DIR"));
        assert!(ec2_compose.content.contains("STREAM_WORKER_CONTROL_TOKEN"));
        assert!(ec2_compose
            .content
            .contains("STREAM_SERVER__RATE_LIMIT_RPS"));
        assert!(ec2_compose
            .content
            .contains("STREAM_SERVER__CORS_ALLOWED_ORIGINS"));
        assert!(ec2_compose.content.contains("STREAM_AUTH__MODE"));
        assert!(ec2_compose
            .content
            .contains("STREAM_AUTH__JWT_HS256_SECRET"));
        assert!(ec2_compose
            .content
            .contains("STREAM_AUTH__PLAYBACK_SIGNING_SECRET"));

        let sp_params = LocalBlueprintParams {
            storage_provider: "r2".to_string(),
            ..LocalBlueprintParams::default()
        };
        let sp = render_storage_profile_blueprint(&sp_params).unwrap();
        assert!(sp.content.contains("${STREAM_STORAGE_ACCESS_KEY_ID}"));
        assert!(sp.content.contains("${STREAM_R2_ACCOUNT_ID}"));

        let crd_yaml = bundle.files.get("eks-multi-cluster-dispatch.yaml").unwrap();
        let crd_val: serde_yaml::Value = serde_yaml::from_str(crd_yaml).unwrap();
        assert_eq!(crd_val["kind"], "DispatchPolicy");
        assert_eq!(crd_val["spec"]["worker_image"], params.worker_image);

        // Observability compose avoids --web.enable-lifecycle and requires ${GRAFANA_ADMIN_PASSWORD}.
        let obs_compose =
            render_observability_bundle("compose", &LocalBlueprintParams::default()).unwrap();
        assert!(!obs_compose.content.contains("--web.enable-lifecycle"));
        assert!(obs_compose.content.contains("${GRAFANA_ADMIN_PASSWORD}"));
        assert!(!obs_compose.content.contains("change-me-in-prod"));
    }

    #[test]
    fn blueprint_id_rejects_path_traversal() {
        let mut params = LocalBlueprintParams::default();
        for bad in ["../../tmp/pwn", "../etc", "foo/bar", "a\\b", "bad id!", ""] {
            if bad.is_empty() {
                assert!(validate_blueprint_storage_id(bad).is_err());
                continue;
            }
            params.storage_id = bad.to_string();
            let err = render_storage_profile_blueprint(&params).unwrap_err();
            assert!(matches!(err, CliError::Validation(_)));
        }
        params.storage_id = "r2_prod-01.eu".to_string();
        let ok = render_storage_profile_blueprint(&params).unwrap();
        assert_eq!(ok.primary_filename, "r2_prod-01.eu-storage-profile.yaml");
    }
}
