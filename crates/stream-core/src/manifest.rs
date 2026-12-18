//! Versioned declarative "Core Box + Attachment Manifest" schema (`PlatformManifestV1`).

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{validate_https_or_loopback_url, validate_webhook_target_url, CoreError, CoreResult};

pub const MANIFEST_API_VERSION: &str = "streamstudio.io/v1alpha1";
pub const MANIFEST_API_VERSION_V1ALPHA2: &str = "streamstudio.io/v1alpha2";
pub const MANIFEST_KIND: &str = "DeploymentManifest";
pub const STORAGE_PROFILE_KIND: &str = "StorageProfile";
pub const RUNTIME_POLICY_KIND: &str = "RuntimePolicy";
pub const DISPATCH_POLICY_KIND: &str = "DispatchPolicy";
pub const TENANT_QUOTA_KIND: &str = "TenantQuota";

/// Alias for declarative manifest resource metadata (`ManifestMetadata`).
pub type ResourceMetadata = ManifestMetadata;

/// Versioned declarative platform topology & attachment contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PlatformManifestV1 {
    pub api_version: String,
    pub kind: String,
    pub metadata: ManifestMetadata,
    pub spec: PlatformManifestSpec,
}

impl Default for PlatformManifestV1 {
    fn default() -> Self {
        Self {
            api_version: MANIFEST_API_VERSION.to_string(),
            kind: MANIFEST_KIND.to_string(),
            metadata: ManifestMetadata::default(),
            spec: PlatformManifestSpec::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ManifestMetadata {
    pub name: String,
    pub environment: Option<String>,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PlatformManifestSpec {
    pub compute: ComputeAttachmentSpec,
    pub metadata_store: MetadataStoreAttachmentSpec,
    pub job_queue: JobQueueAttachmentSpec,
    pub secrets_kms: SecretsKmsAttachmentSpec,
    pub storage_profiles: Vec<StorageProfileManifestSpec>,
    pub auth_idp: AuthIdpAttachmentSpec,
    pub media_defaults: MediaDefaultsSpec,
    #[serde(default)]
    pub retention: RetentionPolicySpec,
    #[serde(default)]
    pub abr_player: AbrPlayerPolicySpec,
    #[serde(default)]
    pub security: SecurityPolicySpec,
    #[serde(default)]
    pub observability: ObservabilitySpec,
    #[serde(default)]
    pub edge_delivery: EdgeDeliveryPolicySpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub playback_plane: Option<PlaybackPlaneSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distributed_transcode: Option<DistributedTranscodeSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quotas: Option<Vec<TenantQuotaSpec>>,
}

/// Tagged multi-infra compute executor configuration (`type: embedded | kubernetes_job | ecs_task | external_webhook`).
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ComputeExecutorSpec {
    Embedded {
        #[serde(default = "default_embedded_topology")]
        topology: String,
        #[serde(default = "default_accel_auto")]
        accel: String,
        #[serde(default = "default_max_concurrent_jobs")]
        max_concurrent_jobs: usize,
        #[serde(default = "default_min_free_staging_gb")]
        min_free_staging_gb: u64,
        #[serde(default)]
        worker_image: Option<String>,
        #[serde(default)]
        autoscaling_hints: BTreeMap<String, String>,
    },
    KubernetesJob {
        #[serde(default = "default_eks_topology")]
        topology: String,
        #[serde(default = "default_accel_auto")]
        accel: String,
        #[serde(default = "default_max_concurrent_jobs")]
        max_concurrent_jobs: usize,
        #[serde(default = "default_min_free_staging_gb")]
        min_free_staging_gb: u64,
        #[serde(default)]
        worker_image: Option<String>,
        #[serde(default)]
        k8s_namespace: Option<String>,
        #[serde(default)]
        k8s_api_endpoint: Option<String>,
        #[serde(default)]
        k8s_ca_cert_pem: Option<String>,
        #[serde(default)]
        k8s_bearer_token_secret_ref: Option<String>,
        #[serde(default)]
        k8s_service_account: Option<String>,
        #[serde(default)]
        k8s_env_from_secrets: Vec<String>,
        #[serde(default)]
        k8s_env_from_configmaps: Vec<String>,
        #[serde(default)]
        k8s_image_pull_secrets: Vec<String>,
        #[serde(default)]
        k8s_cpu_request: Option<String>,
        #[serde(default)]
        k8s_cpu_limit: Option<String>,
        #[serde(default)]
        k8s_memory_request: Option<String>,
        #[serde(default)]
        k8s_memory_limit: Option<String>,
        #[serde(default)]
        k8s_ephemeral_storage_request: Option<String>,
        #[serde(default)]
        k8s_ephemeral_storage_limit: Option<String>,
        #[serde(default)]
        k8s_scratch_size_limit: Option<String>,
        #[serde(default)]
        k8s_node_selector: BTreeMap<String, String>,
        #[serde(default)]
        k8s_ttl_seconds_after_finished: Option<u32>,
        #[serde(default)]
        k8s_run_as_user: Option<u64>,
        #[serde(default)]
        k8s_active_deadline_secs: Option<u64>,
        #[serde(default)]
        k8s_scratch_dir_env: Option<String>,
        #[serde(default)]
        autoscaling_hints: BTreeMap<String, String>,
    },
    EcsTask {
        #[serde(default = "default_ecs_topology")]
        topology: String,
        #[serde(default = "default_accel_auto")]
        accel: String,
        #[serde(default = "default_max_concurrent_jobs")]
        max_concurrent_jobs: usize,
        #[serde(default = "default_min_free_staging_gb")]
        min_free_staging_gb: u64,
        #[serde(default)]
        worker_image: Option<String>,
        #[serde(default)]
        ecs_cluster: Option<String>,
        #[serde(default)]
        ecs_task_definition: Option<String>,
        #[serde(default)]
        ecs_container_name: Option<String>,
        #[serde(default)]
        ecs_spot_fallback: bool,
        #[serde(default)]
        ecs_region: Option<String>,
        #[serde(default)]
        ecs_launch_type: Option<String>,
        #[serde(default)]
        ecs_subnets: Vec<String>,
        #[serde(default)]
        ecs_security_groups: Vec<String>,
        #[serde(default)]
        ecs_assign_public_ip: bool,
        #[serde(default)]
        ecs_task_cpu: Option<String>,
        #[serde(default)]
        ecs_task_memory: Option<String>,
        #[serde(default)]
        ecs_ephemeral_storage_gib: Option<u32>,
        #[serde(default)]
        autoscaling_hints: BTreeMap<String, String>,
    },
    ExternalWebhook {
        #[serde(default = "default_remote_topology")]
        topology: String,
        #[serde(default = "default_accel_auto")]
        accel: String,
        #[serde(default = "default_max_concurrent_jobs")]
        max_concurrent_jobs: usize,
        #[serde(default = "default_min_free_staging_gb")]
        min_free_staging_gb: u64,
        #[serde(default)]
        worker_image: Option<String>,
        #[serde(default)]
        webhook_url: Option<String>,
        #[serde(default)]
        webhook_envelope_mode: Option<String>,
        #[serde(default)]
        autoscaling_hints: BTreeMap<String, String>,
    },
}

fn default_embedded_topology() -> String {
    "embedded".to_string()
}
fn default_eks_topology() -> String {
    "eks".to_string()
}
fn default_ecs_topology() -> String {
    "ecs".to_string()
}
fn default_remote_topology() -> String {
    "remote_worker".to_string()
}
fn default_accel_auto() -> String {
    "auto".to_string()
}
fn default_max_concurrent_jobs() -> usize {
    2
}
fn default_min_free_staging_gb() -> u64 {
    1
}

impl From<ComputeExecutorSpec> for ComputeAttachmentSpec {
    fn from(spec: ComputeExecutorSpec) -> Self {
        match spec {
            ComputeExecutorSpec::Embedded {
                topology,
                accel,
                max_concurrent_jobs,
                min_free_staging_gb,
                worker_image,
                autoscaling_hints,
            } => Self {
                topology,
                worker_executor: "embedded".to_string(),
                accel,
                max_concurrent_jobs,
                min_free_staging_gb,
                worker_image,
                autoscaling_hints,
                ..Self::default()
            },
            ComputeExecutorSpec::KubernetesJob {
                topology,
                accel,
                max_concurrent_jobs,
                min_free_staging_gb,
                worker_image,
                k8s_namespace,
                k8s_api_endpoint,
                k8s_ca_cert_pem,
                k8s_bearer_token_secret_ref,
                k8s_service_account,
                k8s_env_from_secrets,
                k8s_env_from_configmaps,
                k8s_image_pull_secrets,
                k8s_cpu_request,
                k8s_cpu_limit,
                k8s_memory_request,
                k8s_memory_limit,
                k8s_ephemeral_storage_request,
                k8s_ephemeral_storage_limit,
                k8s_scratch_size_limit,
                k8s_node_selector,
                k8s_ttl_seconds_after_finished,
                k8s_run_as_user,
                k8s_active_deadline_secs,
                k8s_scratch_dir_env,
                autoscaling_hints,
            } => Self {
                topology,
                worker_executor: "kubernetes_job".to_string(),
                accel,
                max_concurrent_jobs,
                min_free_staging_gb,
                k8s_namespace,
                k8s_api_endpoint,
                k8s_ca_cert_pem,
                k8s_bearer_token_secret_ref,
                k8s_service_account,
                k8s_env_from_secrets,
                k8s_env_from_configmaps,
                k8s_image_pull_secrets,
                k8s_cpu_request,
                k8s_cpu_limit,
                k8s_memory_request,
                k8s_memory_limit,
                k8s_ephemeral_storage_request,
                k8s_ephemeral_storage_limit,
                k8s_scratch_size_limit,
                k8s_node_selector,
                k8s_ttl_seconds_after_finished,
                k8s_run_as_user,
                k8s_active_deadline_secs,
                k8s_scratch_dir_env,
                worker_image,
                autoscaling_hints,
                ..Self::default()
            },
            ComputeExecutorSpec::EcsTask {
                topology,
                accel,
                max_concurrent_jobs,
                min_free_staging_gb,
                worker_image,
                ecs_cluster,
                ecs_task_definition,
                ecs_container_name,
                ecs_spot_fallback,
                ecs_region,
                ecs_launch_type,
                ecs_subnets,
                ecs_security_groups,
                ecs_assign_public_ip,
                ecs_task_cpu,
                ecs_task_memory,
                ecs_ephemeral_storage_gib,
                autoscaling_hints,
            } => Self {
                topology,
                worker_executor: "ecs_task".to_string(),
                accel,
                max_concurrent_jobs,
                min_free_staging_gb,
                worker_image,
                ecs_cluster,
                ecs_task_definition,
                ecs_container_name,
                ecs_spot_fallback,
                ecs_region,
                ecs_launch_type,
                ecs_subnets,
                ecs_security_groups,
                ecs_assign_public_ip,
                ecs_task_cpu,
                ecs_task_memory,
                ecs_ephemeral_storage_gib,
                autoscaling_hints,
                ..Self::default()
            },
            ComputeExecutorSpec::ExternalWebhook {
                topology,
                accel,
                max_concurrent_jobs,
                min_free_staging_gb,
                worker_image,
                webhook_url,
                webhook_envelope_mode,
                autoscaling_hints,
            } => Self {
                topology,
                worker_executor: "external_webhook".to_string(),
                accel,
                max_concurrent_jobs,
                min_free_staging_gb,
                worker_image,
                webhook_url,
                webhook_envelope_mode,
                autoscaling_hints,
                ..Self::default()
            },
        }
    }
}

/// Tagged metadata store specification (`type: sqlite | postgres`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum MetadataStoreSpec {
    Sqlite {
        #[serde(default = "default_meta_max_connections")]
        max_connections: u32,
    },
    Postgres {
        #[serde(default = "default_meta_max_connections")]
        max_connections: u32,
        #[serde(default)]
        read_replica_url_secret: Option<String>,
    },
}

fn default_meta_max_connections() -> u32 {
    16
}

impl From<MetadataStoreSpec> for MetadataStoreAttachmentSpec {
    fn from(spec: MetadataStoreSpec) -> Self {
        match spec {
            MetadataStoreSpec::Sqlite { max_connections } => Self {
                provider: "sqlite".to_string(),
                max_connections,
                read_replica_url_secret: None,
            },
            MetadataStoreSpec::Postgres {
                max_connections,
                read_replica_url_secret,
            } => Self {
                provider: "postgres".to_string(),
                max_connections,
                read_replica_url_secret,
            },
        }
    }
}

/// Tagged job queue provider specification (`type: sql_poll | redis_streams | http_bridge`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum JobQueueProviderSpec {
    SqlPoll {
        #[serde(default = "default_queue_visibility_secs")]
        visibility_secs: u64,
    },
    RedisStreams {
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        queue_name: Option<String>,
        #[serde(default = "default_queue_visibility_secs")]
        visibility_secs: u64,
        #[serde(default)]
        dlq_name: Option<String>,
    },
    HttpBridge {
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        queue_name: Option<String>,
        #[serde(default = "default_queue_visibility_secs")]
        visibility_secs: u64,
        #[serde(default)]
        dlq_name: Option<String>,
    },
}

fn default_queue_visibility_secs() -> u64 {
    60
}

impl From<JobQueueProviderSpec> for JobQueueAttachmentSpec {
    fn from(spec: JobQueueProviderSpec) -> Self {
        match spec {
            JobQueueProviderSpec::SqlPoll { visibility_secs } => Self {
                provider: "sql_poll".to_string(),
                endpoint: None,
                queue_name: None,
                visibility_secs,
                dlq_name: None,
            },
            JobQueueProviderSpec::RedisStreams {
                endpoint,
                queue_name,
                visibility_secs,
                dlq_name,
            } => Self {
                provider: "redis_streams".to_string(),
                endpoint,
                queue_name,
                visibility_secs,
                dlq_name,
            },
            JobQueueProviderSpec::HttpBridge {
                endpoint,
                queue_name,
                visibility_secs,
                dlq_name,
            } => Self {
                provider: "http_bridge".to_string(),
                endpoint,
                queue_name,
                visibility_secs,
                dlq_name,
            },
        }
    }
}

/// Tagged KMS / secret cipher provider specification (`type: local_aead | vault_transit | aws_kms`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum SecretsKmsProviderSpec {
    LocalAead {},
    VaultTransit { key_ref: Option<String> },
    AwsKms { key_ref: Option<String> },
}

impl From<SecretsKmsProviderSpec> for SecretsKmsAttachmentSpec {
    fn from(spec: SecretsKmsProviderSpec) -> Self {
        match spec {
            SecretsKmsProviderSpec::LocalAead {} => Self {
                provider: "local_aead".to_string(),
                key_ref: None,
            },
            SecretsKmsProviderSpec::VaultTransit { key_ref } => Self {
                provider: "vault_transit".to_string(),
                key_ref,
            },
            SecretsKmsProviderSpec::AwsKms { key_ref } => Self {
                provider: "aws_kms".to_string(),
                key_ref,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "snake_case")]
struct LegacyComputeAttachmentWire {
    pub topology: String,
    pub worker_executor: String,
    pub accel: String,
    pub max_concurrent_jobs: usize,
    pub min_free_staging_gb: u64,
    pub k8s_namespace: Option<String>,
    pub k8s_api_endpoint: Option<String>,
    pub k8s_ca_cert_pem: Option<String>,
    pub k8s_bearer_token_secret_ref: Option<String>,
    pub k8s_service_account: Option<String>,
    pub k8s_env_from_secrets: Vec<String>,
    pub k8s_env_from_configmaps: Vec<String>,
    pub k8s_image_pull_secrets: Vec<String>,
    pub k8s_cpu_request: Option<String>,
    pub k8s_cpu_limit: Option<String>,
    pub k8s_memory_request: Option<String>,
    pub k8s_memory_limit: Option<String>,
    pub k8s_ephemeral_storage_request: Option<String>,
    pub k8s_ephemeral_storage_limit: Option<String>,
    pub k8s_scratch_size_limit: Option<String>,
    pub k8s_node_selector: BTreeMap<String, String>,
    pub k8s_ttl_seconds_after_finished: Option<u32>,
    pub k8s_run_as_user: Option<u64>,
    pub k8s_active_deadline_secs: Option<u64>,
    pub k8s_scratch_dir_env: Option<String>,
    pub worker_image: Option<String>,
    pub ecs_cluster: Option<String>,
    pub ecs_task_definition: Option<String>,
    pub ecs_container_name: Option<String>,
    pub ecs_spot_fallback: bool,
    pub ecs_region: Option<String>,
    pub ecs_launch_type: Option<String>,
    pub ecs_subnets: Vec<String>,
    pub ecs_security_groups: Vec<String>,
    pub ecs_assign_public_ip: bool,
    pub ecs_task_cpu: Option<String>,
    pub ecs_task_memory: Option<String>,
    pub ecs_ephemeral_storage_gib: Option<u32>,
    pub webhook_url: Option<String>,
    pub webhook_envelope_mode: Option<String>,
    pub autoscaling_hints: BTreeMap<String, String>,
}

impl Default for LegacyComputeAttachmentWire {
    fn default() -> Self {
        let d = ComputeAttachmentSpec::default();
        Self {
            topology: d.topology,
            worker_executor: d.worker_executor,
            accel: d.accel,
            max_concurrent_jobs: d.max_concurrent_jobs,
            min_free_staging_gb: d.min_free_staging_gb,
            k8s_namespace: d.k8s_namespace,
            k8s_api_endpoint: d.k8s_api_endpoint,
            k8s_ca_cert_pem: d.k8s_ca_cert_pem,
            k8s_bearer_token_secret_ref: d.k8s_bearer_token_secret_ref,
            k8s_service_account: d.k8s_service_account,
            k8s_env_from_secrets: d.k8s_env_from_secrets,
            k8s_env_from_configmaps: d.k8s_env_from_configmaps,
            k8s_image_pull_secrets: d.k8s_image_pull_secrets,
            k8s_cpu_request: d.k8s_cpu_request,
            k8s_cpu_limit: d.k8s_cpu_limit,
            k8s_memory_request: d.k8s_memory_request,
            k8s_memory_limit: d.k8s_memory_limit,
            k8s_ephemeral_storage_request: d.k8s_ephemeral_storage_request,
            k8s_ephemeral_storage_limit: d.k8s_ephemeral_storage_limit,
            k8s_scratch_size_limit: d.k8s_scratch_size_limit,
            k8s_node_selector: d.k8s_node_selector,
            k8s_ttl_seconds_after_finished: d.k8s_ttl_seconds_after_finished,
            k8s_run_as_user: d.k8s_run_as_user,
            k8s_active_deadline_secs: d.k8s_active_deadline_secs,
            k8s_scratch_dir_env: d.k8s_scratch_dir_env,
            worker_image: d.worker_image,
            ecs_cluster: d.ecs_cluster,
            ecs_task_definition: d.ecs_task_definition,
            ecs_container_name: d.ecs_container_name,
            ecs_spot_fallback: d.ecs_spot_fallback,
            ecs_region: d.ecs_region,
            ecs_launch_type: d.ecs_launch_type,
            ecs_subnets: d.ecs_subnets,
            ecs_security_groups: d.ecs_security_groups,
            ecs_assign_public_ip: d.ecs_assign_public_ip,
            ecs_task_cpu: d.ecs_task_cpu,
            ecs_task_memory: d.ecs_task_memory,
            ecs_ephemeral_storage_gib: d.ecs_ephemeral_storage_gib,
            webhook_url: d.webhook_url,
            webhook_envelope_mode: d.webhook_envelope_mode,
            autoscaling_hints: d.autoscaling_hints,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ComputeAttachmentSpec {
    /// Target infrastructure topology: `embedded`, `ecs`, `eks`, or `remote_worker`.
    pub topology: String,
    /// Worker dispatch executor: `embedded`, `kubernetes_job`, `ecs_task`, or `external_webhook`.
    pub worker_executor: String,
    pub accel: String,
    pub max_concurrent_jobs: usize,
    pub min_free_staging_gb: u64,
    pub k8s_namespace: Option<String>,
    pub k8s_api_endpoint: Option<String>,
    pub k8s_ca_cert_pem: Option<String>,
    pub k8s_bearer_token_secret_ref: Option<String>,
    pub k8s_service_account: Option<String>,
    #[serde(default)]
    pub k8s_env_from_secrets: Vec<String>,
    #[serde(default)]
    pub k8s_env_from_configmaps: Vec<String>,
    #[serde(default)]
    pub k8s_image_pull_secrets: Vec<String>,
    pub k8s_cpu_request: Option<String>,
    pub k8s_cpu_limit: Option<String>,
    pub k8s_memory_request: Option<String>,
    pub k8s_memory_limit: Option<String>,
    pub k8s_ephemeral_storage_request: Option<String>,
    pub k8s_ephemeral_storage_limit: Option<String>,
    pub k8s_scratch_size_limit: Option<String>,
    #[serde(default)]
    pub k8s_node_selector: BTreeMap<String, String>,
    pub k8s_ttl_seconds_after_finished: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub k8s_run_as_user: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub k8s_active_deadline_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub k8s_scratch_dir_env: Option<String>,
    pub worker_image: Option<String>,
    pub ecs_cluster: Option<String>,
    pub ecs_task_definition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ecs_container_name: Option<String>,
    #[serde(default)]
    pub ecs_spot_fallback: bool,
    pub ecs_region: Option<String>,
    pub ecs_launch_type: Option<String>,
    #[serde(default)]
    pub ecs_subnets: Vec<String>,
    #[serde(default)]
    pub ecs_security_groups: Vec<String>,
    #[serde(default)]
    pub ecs_assign_public_ip: bool,
    pub ecs_task_cpu: Option<String>,
    pub ecs_task_memory: Option<String>,
    pub ecs_ephemeral_storage_gib: Option<u32>,
    pub webhook_url: Option<String>,
    pub webhook_envelope_mode: Option<String>,
    pub autoscaling_hints: BTreeMap<String, String>,
}

impl Default for ComputeAttachmentSpec {
    fn default() -> Self {
        Self {
            topology: "embedded".to_string(),
            worker_executor: "embedded".to_string(),
            accel: "auto".to_string(),
            max_concurrent_jobs: 2,
            min_free_staging_gb: 1,
            k8s_namespace: None,
            k8s_api_endpoint: None,
            k8s_ca_cert_pem: None,
            k8s_bearer_token_secret_ref: None,
            k8s_service_account: None,
            k8s_env_from_secrets: Vec::new(),
            k8s_env_from_configmaps: Vec::new(),
            k8s_image_pull_secrets: Vec::new(),
            k8s_cpu_request: None,
            k8s_cpu_limit: None,
            k8s_memory_request: None,
            k8s_memory_limit: None,
            k8s_ephemeral_storage_request: None,
            k8s_ephemeral_storage_limit: None,
            k8s_scratch_size_limit: None,
            k8s_node_selector: BTreeMap::new(),
            k8s_ttl_seconds_after_finished: None,
            k8s_run_as_user: None,
            k8s_active_deadline_secs: None,
            k8s_scratch_dir_env: None,
            worker_image: None,
            ecs_cluster: None,
            ecs_task_definition: None,
            ecs_container_name: None,
            ecs_spot_fallback: false,
            ecs_region: None,
            ecs_launch_type: None,
            ecs_subnets: Vec::new(),
            ecs_security_groups: Vec::new(),
            ecs_assign_public_ip: false,
            ecs_task_cpu: None,
            ecs_task_memory: None,
            ecs_ephemeral_storage_gib: None,
            webhook_url: None,
            webhook_envelope_mode: None,
            autoscaling_hints: BTreeMap::new(),
        }
    }
}

impl<'de> Deserialize<'de> for ComputeAttachmentSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = serde_json::Value::deserialize(deserializer)?;
        if raw.get("type").is_some() {
            let tagged: ComputeExecutorSpec =
                serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
            return Ok(tagged.into());
        }
        let legacy: LegacyComputeAttachmentWire =
            serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
        Ok(Self {
            topology: legacy.topology,
            worker_executor: legacy.worker_executor,
            accel: legacy.accel,
            max_concurrent_jobs: legacy.max_concurrent_jobs,
            min_free_staging_gb: legacy.min_free_staging_gb,
            k8s_namespace: legacy.k8s_namespace,
            k8s_api_endpoint: legacy.k8s_api_endpoint,
            k8s_ca_cert_pem: legacy.k8s_ca_cert_pem,
            k8s_bearer_token_secret_ref: legacy.k8s_bearer_token_secret_ref,
            k8s_service_account: legacy.k8s_service_account,
            k8s_env_from_secrets: legacy.k8s_env_from_secrets,
            k8s_env_from_configmaps: legacy.k8s_env_from_configmaps,
            k8s_image_pull_secrets: legacy.k8s_image_pull_secrets,
            k8s_cpu_request: legacy.k8s_cpu_request,
            k8s_cpu_limit: legacy.k8s_cpu_limit,
            k8s_memory_request: legacy.k8s_memory_request,
            k8s_memory_limit: legacy.k8s_memory_limit,
            k8s_ephemeral_storage_request: legacy.k8s_ephemeral_storage_request,
            k8s_ephemeral_storage_limit: legacy.k8s_ephemeral_storage_limit,
            k8s_scratch_size_limit: legacy.k8s_scratch_size_limit,
            k8s_node_selector: legacy.k8s_node_selector,
            k8s_ttl_seconds_after_finished: legacy.k8s_ttl_seconds_after_finished,
            k8s_run_as_user: legacy.k8s_run_as_user,
            k8s_active_deadline_secs: legacy.k8s_active_deadline_secs,
            k8s_scratch_dir_env: legacy.k8s_scratch_dir_env,
            worker_image: legacy.worker_image,
            ecs_cluster: legacy.ecs_cluster,
            ecs_task_definition: legacy.ecs_task_definition,
            ecs_container_name: legacy.ecs_container_name,
            ecs_spot_fallback: legacy.ecs_spot_fallback,
            ecs_region: legacy.ecs_region,
            ecs_launch_type: legacy.ecs_launch_type,
            ecs_subnets: legacy.ecs_subnets,
            ecs_security_groups: legacy.ecs_security_groups,
            ecs_assign_public_ip: legacy.ecs_assign_public_ip,
            ecs_task_cpu: legacy.ecs_task_cpu,
            ecs_task_memory: legacy.ecs_task_memory,
            ecs_ephemeral_storage_gib: legacy.ecs_ephemeral_storage_gib,
            webhook_url: legacy.webhook_url,
            webhook_envelope_mode: legacy.webhook_envelope_mode,
            autoscaling_hints: legacy.autoscaling_hints,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct LegacyMetadataStoreAttachmentWire {
    pub provider: String,
    pub max_connections: u32,
    pub read_replica_url_secret: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetadataStoreAttachmentSpec {
    pub provider: String,
    pub max_connections: u32,
    pub read_replica_url_secret: Option<String>,
}

impl<'de> Deserialize<'de> for MetadataStoreAttachmentSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = serde_json::Value::deserialize(deserializer)?;
        if raw.get("type").is_some() {
            let tagged: MetadataStoreSpec =
                serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
            return Ok(tagged.into());
        }
        let legacy: LegacyMetadataStoreAttachmentWire =
            serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
        Ok(Self {
            provider: if legacy.provider.is_empty() {
                "sqlite".to_string()
            } else {
                legacy.provider
            },
            max_connections: if legacy.max_connections == 0 {
                16
            } else {
                legacy.max_connections
            },
            read_replica_url_secret: legacy.read_replica_url_secret,
        })
    }
}

impl MetadataStoreAttachmentSpec {
    /// Returns a copy with embedded credentials scrubbed from `read_replica_url_secret`.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        if let Some(raw) = copy.read_replica_url_secret.as_deref() {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                copy.read_replica_url_secret = None;
            } else if trimmed.starts_with("secret://") {
                copy.read_replica_url_secret = Some(trimmed.to_string());
            } else if trimmed.contains("://") {
                copy.read_replica_url_secret = Some(redact_url_userinfo(trimmed));
            } else {
                copy.read_replica_url_secret = Some("secret://metadata/read-replica".to_string());
            }
        }
        copy
    }
}

impl Default for MetadataStoreAttachmentSpec {
    fn default() -> Self {
        Self {
            provider: "sqlite".to_string(),
            max_connections: 16,
            read_replica_url_secret: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct LegacyJobQueueAttachmentWire {
    pub provider: String,
    pub endpoint: Option<String>,
    pub queue_name: Option<String>,
    pub visibility_secs: u64,
    pub dlq_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct JobQueueAttachmentSpec {
    pub provider: String,
    pub endpoint: Option<String>,
    pub queue_name: Option<String>,
    pub visibility_secs: u64,
    pub dlq_name: Option<String>,
}

impl<'de> Deserialize<'de> for JobQueueAttachmentSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = serde_json::Value::deserialize(deserializer)?;
        if raw.get("type").is_some() {
            let tagged: JobQueueProviderSpec =
                serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
            return Ok(tagged.into());
        }
        let defaults = Self::default();
        let mut legacy: LegacyJobQueueAttachmentWire =
            serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
        if legacy.provider.is_empty() {
            legacy.provider = defaults.provider;
        }
        if legacy.visibility_secs == 0 {
            legacy.visibility_secs = defaults.visibility_secs;
        }
        Ok(Self {
            provider: legacy.provider,
            endpoint: legacy.endpoint,
            queue_name: legacy.queue_name,
            visibility_secs: legacy.visibility_secs,
            dlq_name: legacy.dlq_name,
        })
    }
}

impl JobQueueAttachmentSpec {
    /// Returns a copy with any embedded URL userinfo credentials scrubbed from `endpoint`.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.endpoint = copy.endpoint.as_deref().map(redact_url_userinfo);
        copy
    }
}

impl Default for JobQueueAttachmentSpec {
    fn default() -> Self {
        Self {
            provider: "sql_poll".to_string(),
            endpoint: None,
            queue_name: None,
            visibility_secs: 60,
            dlq_name: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct LegacySecretsKmsAttachmentWire {
    pub provider: String,
    pub key_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SecretsKmsAttachmentSpec {
    pub provider: String,
    pub key_ref: Option<String>,
}

impl<'de> Deserialize<'de> for SecretsKmsAttachmentSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = serde_json::Value::deserialize(deserializer)?;
        if raw.get("type").is_some() {
            let tagged: SecretsKmsProviderSpec =
                serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
            return Ok(tagged.into());
        }
        let legacy: LegacySecretsKmsAttachmentWire =
            serde_json::from_value(raw).map_err(serde::de::Error::custom)?;
        Ok(Self {
            provider: if legacy.provider.is_empty() {
                "local_aead".to_string()
            } else {
                legacy.provider
            },
            key_ref: legacy.key_ref,
        })
    }
}

impl Default for SecretsKmsAttachmentSpec {
    fn default() -> Self {
        Self {
            provider: "local_aead".to_string(),
            key_ref: None,
        }
    }
}

/// Declarative external storage profile entry attached to the Core Box.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageProfileManifestSpec {
    pub id: String,
    pub tenant_id: Option<String>,
    pub provider: String,
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub account_id: Option<String>,
    pub public_base_url: Option<String>,
    pub upload_mode: Option<String>,
    pub delete_raw_after_ready: bool,
    pub is_default_upload: bool,
    pub enabled: bool,
    pub edge_delivery: Option<String>,
    pub signed_url_ttl_secs: Option<u64>,
    pub secret_ref: Option<String>,
    /// Write-only credentials accepted on `apply` and redacted to `None` on `export`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<String>,
}

impl Default for StorageProfileManifestSpec {
    fn default() -> Self {
        Self {
            id: String::new(),
            tenant_id: None,
            provider: "r2".to_string(),
            bucket: None,
            endpoint: None,
            region: None,
            account_id: None,
            public_base_url: None,
            upload_mode: None,
            delete_raw_after_ready: false,
            is_default_upload: false,
            enabled: true,
            edge_delivery: None,
            signed_url_ttl_secs: None,
            secret_ref: None,
            access_key_id: None,
            secret_access_key: None,
        }
    }
}

impl fmt::Debug for StorageProfileManifestSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageProfileManifestSpec")
            .field("id", &self.id)
            .field("tenant_id", &self.tenant_id)
            .field("provider", &self.provider)
            .field("bucket", &self.bucket)
            .field("secret_ref", &self.secret_ref)
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuthIdpAttachmentSpec {
    pub mode: String,
    pub issuer: Option<String>,
    pub jwks_uri: Option<String>,
    pub audience: Option<String>,
    pub tenant_claim: Option<String>,
}

impl AuthIdpAttachmentSpec {
    /// Returns a copy with any embedded URL userinfo credentials scrubbed from `jwks_uri`.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.jwks_uri = copy.jwks_uri.as_deref().map(redact_url_userinfo);
        copy
    }
}

impl Default for AuthIdpAttachmentSpec {
    fn default() -> Self {
        Self {
            mode: "disabled".to_string(),
            issuer: None,
            jwks_uri: None,
            audience: None,
            tenant_claim: Some("tenant_id".to_string()),
        }
    }
}

fn default_segment_duration_secs() -> u32 {
    4
}

fn default_gop_size() -> u32 {
    96
}

fn default_distributed_split_min_secs() -> u64 {
    300
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MediaDefaultsSpec {
    pub profiles: Vec<String>,
    pub remux_if_compatible: bool,
    pub encryption_mode: String,
    pub encode_preset: String,
    pub ffmpeg_threads: usize,
    #[serde(default)]
    pub max_fps: Option<u32>,
    #[serde(default = "default_segment_duration_secs")]
    pub segment_duration_secs: u32,
    #[serde(default = "default_gop_size")]
    pub gop_size: u32,
    #[serde(default)]
    pub distributed_chunking: bool,
    #[serde(default = "default_distributed_split_min_secs")]
    pub distributed_split_min_secs: u64,
}

impl Default for MediaDefaultsSpec {
    fn default() -> Self {
        Self {
            profiles: vec![
                "360p".to_string(),
                "480p".to_string(),
                "720p".to_string(),
                "1080p".to_string(),
            ],
            remux_if_compatible: false,
            encryption_mode: "none".to_string(),
            encode_preset: "veryfast".to_string(),
            ffmpeg_threads: 0,
            max_fps: None,
            segment_duration_secs: default_segment_duration_secs(),
            gop_size: default_gop_size(),
            distributed_chunking: false,
            distributed_split_min_secs: default_distributed_split_min_secs(),
        }
    }
}

fn default_upload_retention_secs() -> u64 {
    172_800
}
fn default_recommended_chunk_bytes() -> u64 {
    8 * 1024 * 1024
}
fn default_deletion_batch_size() -> usize {
    1000
}
fn default_deletion_max_retries() -> u32 {
    12
}
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionPolicySpec {
    #[serde(default = "default_upload_retention_secs")]
    pub upload_retention_secs: u64,
    #[serde(default = "default_true")]
    pub enable_upload_resumption: bool,
    #[serde(default = "default_recommended_chunk_bytes")]
    pub recommended_chunk_bytes: u64,
    #[serde(default = "default_deletion_batch_size")]
    pub deletion_batch_size: usize,
    #[serde(default = "default_deletion_max_retries")]
    pub deletion_max_retries: u32,
}

impl Default for RetentionPolicySpec {
    fn default() -> Self {
        Self {
            upload_retention_secs: default_upload_retention_secs(),
            enable_upload_resumption: true,
            recommended_chunk_bytes: default_recommended_chunk_bytes(),
            deletion_batch_size: default_deletion_batch_size(),
            deletion_max_retries: default_deletion_max_retries(),
        }
    }
}

fn default_abr_strategy() -> String {
    "youtube_balanced".to_string()
}
fn default_bandwidth_bps() -> u64 {
    8_000_000
}
fn default_min_payload_sample_bytes() -> u64 {
    65_536
}
fn default_min_buffer_secs() -> u32 {
    8
}
fn default_max_buffer_secs() -> u32 {
    30
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AbrPlayerPolicySpec {
    #[serde(default = "default_abr_strategy")]
    pub strategy: String,
    #[serde(default = "default_bandwidth_bps")]
    pub default_bandwidth_bps: u64,
    #[serde(default = "default_min_payload_sample_bytes")]
    pub min_payload_sample_bytes: u64,
    #[serde(default = "default_min_buffer_secs")]
    pub min_buffer_secs: u32,
    #[serde(default = "default_max_buffer_secs")]
    pub max_buffer_secs: u32,
    #[serde(default = "default_true")]
    pub direct_segment_uris: bool,
    #[serde(default = "default_true")]
    pub cookie_enabled: bool,
}

impl Default for AbrPlayerPolicySpec {
    fn default() -> Self {
        Self {
            strategy: default_abr_strategy(),
            default_bandwidth_bps: default_bandwidth_bps(),
            min_payload_sample_bytes: default_min_payload_sample_bytes(),
            min_buffer_secs: default_min_buffer_secs(),
            max_buffer_secs: default_max_buffer_secs(),
            direct_segment_uris: true,
            cookie_enabled: true,
        }
    }
}

fn default_edge_signed_url_ttl_secs() -> u64 {
    300
}
fn default_cloudfront_prefix_bucket_secs() -> u64 {
    60
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EdgeDeliveryPolicySpec {
    pub edge_signing_mode: Option<String>,
    #[serde(default = "default_edge_signed_url_ttl_secs")]
    pub signed_url_ttl_secs: u64,
    #[serde(default = "default_cloudfront_prefix_bucket_secs")]
    pub cloudfront_prefix_bucket_secs: u64,
    pub redirect_segments_to_public_url: Option<bool>,
}

impl Default for EdgeDeliveryPolicySpec {
    fn default() -> Self {
        Self {
            edge_signing_mode: None,
            signed_url_ttl_secs: default_edge_signed_url_ttl_secs(),
            cloudfront_prefix_bucket_secs: default_cloudfront_prefix_bucket_secs(),
            redirect_segments_to_public_url: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SecurityPolicySpec {
    #[serde(default)]
    pub embed_frame_ancestors: Vec<String>,
    #[serde(default = "default_true")]
    pub enable_hsts: bool,
    #[serde(default)]
    pub csp_extra_media_origins: Vec<String>,
}

impl Default for SecurityPolicySpec {
    fn default() -> Self {
        Self {
            embed_frame_ancestors: Vec::new(),
            enable_hsts: true,
            csp_extra_media_origins: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObservabilitySpec {
    #[serde(default = "default_true")]
    pub prometheus_enabled: bool,
    #[serde(default = "default_true")]
    pub grafana_enabled: bool,
    pub scrape_interval: String,
    pub worker_metrics_listen_addr: Option<String>,
}

impl Default for ObservabilitySpec {
    fn default() -> Self {
        Self {
            prometheus_enabled: true,
            grafana_enabled: true,
            scrape_interval: "15s".to_string(),
            worker_metrics_listen_addr: None,
        }
    }
}

/// Independent declarative `StorageProfile` manifest resource (`kind: "StorageProfile"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageProfileResource {
    pub api_version: String,
    pub kind: String,
    pub metadata: ManifestMetadata,
    pub spec: StorageProfileManifestSpec,
}

impl Default for StorageProfileResource {
    fn default() -> Self {
        Self {
            api_version: MANIFEST_API_VERSION.to_string(),
            kind: STORAGE_PROFILE_KIND.to_string(),
            metadata: ManifestMetadata::default(),
            spec: StorageProfileManifestSpec::default(),
        }
    }
}

/// Optional playback-plane policy block (`streamstudio.io/v1alpha2` additive schema).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PlaybackPlaneSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_mode: Option<crate::AuthMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cookie_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suppress_unsigned_direct_urls: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streams_rate_limit_rps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streams_rate_limit_burst: Option<u32>,
}

/// Optional distributed GOP-split transcode policy block (`streamstudio.io/v1alpha2` additive schema).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DistributedTranscodeSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_min_secs: Option<u64>,
}

/// Declarative per-tenant admission and media processing quota specification (`kind: "TenantQuota"`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TenantQuotaSpec {
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_storage_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_uploads: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_active_jobs: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_video_duration_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_source_pixels: Option<u64>,
}

impl From<&crate::TenantQuotaPolicy> for TenantQuotaSpec {
    fn from(policy: &crate::TenantQuotaPolicy) -> Self {
        Self {
            tenant_id: policy.tenant_id.clone(),
            max_storage_bytes: policy.max_storage_bytes,
            max_concurrent_uploads: policy.max_concurrent_uploads,
            max_active_jobs: policy.max_active_jobs,
            max_video_duration_secs: policy.max_video_duration_secs,
            max_source_pixels: policy.max_source_pixels,
        }
    }
}

impl TenantQuotaSpec {
    /// Validates `tenant_id` and integer bounds compatible with metadata storage (`0..=i32::MAX` for counts).
    pub fn validate(&self) -> CoreResult<()> {
        crate::validate_tenant_quota_id(&self.tenant_id)?;
        if let Some(v) = self.max_concurrent_uploads {
            if i32::try_from(v).is_err() {
                return Err(CoreError::Validation(format!(
                    "spec.max_concurrent_uploads ({v}) must be between 0 and {}",
                    i32::MAX
                )));
            }
        }
        if let Some(v) = self.max_active_jobs {
            if i32::try_from(v).is_err() {
                return Err(CoreError::Validation(format!(
                    "spec.max_active_jobs ({v}) must be between 0 and {}",
                    i32::MAX
                )));
            }
        }
        if let Some(v) = self.max_storage_bytes {
            if i64::try_from(v).is_err() {
                return Err(CoreError::Validation(format!(
                    "spec.max_storage_bytes ({v}) exceeds maximum supported 64-bit signed integer"
                )));
            }
        }
        if let Some(v) = self.max_video_duration_secs {
            if i64::try_from(v).is_err() {
                return Err(CoreError::Validation(format!(
                    "spec.max_video_duration_secs ({v}) exceeds maximum supported 64-bit signed integer"
                )));
            }
        }
        if let Some(v) = self.max_source_pixels {
            if i64::try_from(v).is_err() {
                return Err(CoreError::Validation(format!(
                    "spec.max_source_pixels ({v}) exceeds maximum supported 64-bit signed integer"
                )));
            }
        }
        Ok(())
    }

    /// Validates and converts this manifest spec into a [`crate::TenantQuotaPolicy`].
    pub fn to_policy(&self) -> CoreResult<crate::TenantQuotaPolicy> {
        self.validate()?;
        let tenant_id = crate::validate_tenant_quota_id(&self.tenant_id)?;
        Ok(crate::TenantQuotaPolicy {
            tenant_id,
            max_storage_bytes: self.max_storage_bytes,
            max_concurrent_uploads: self.max_concurrent_uploads,
            max_active_jobs: self.max_active_jobs,
            max_video_duration_secs: self.max_video_duration_secs,
            max_source_pixels: self.max_source_pixels,
            updated_at: chrono::Utc::now(),
        })
    }
}

/// Independent declarative `TenantQuota` manifest resource (`kind: "TenantQuota"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TenantQuotaResource {
    pub api_version: String,
    pub kind: String,
    pub metadata: ResourceMetadata,
    pub spec: TenantQuotaSpec,
}

impl Default for TenantQuotaResource {
    fn default() -> Self {
        Self {
            api_version: MANIFEST_API_VERSION_V1ALPHA2.to_string(),
            kind: TENANT_QUOTA_KIND.to_string(),
            metadata: ResourceMetadata::default(),
            spec: TenantQuotaSpec::default(),
        }
    }
}

/// Specification payload for an independent `RuntimePolicy` resource.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimePolicySpec {
    pub auth_idp: AuthIdpAttachmentSpec,
    pub media_defaults: MediaDefaultsSpec,
    pub retention: RetentionPolicySpec,
    pub abr_player: AbrPlayerPolicySpec,
    pub security: SecurityPolicySpec,
    pub observability: ObservabilitySpec,
    #[serde(default)]
    pub edge_delivery: EdgeDeliveryPolicySpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub playback_plane: Option<PlaybackPlaneSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distributed_transcode: Option<DistributedTranscodeSpec>,
}

/// Independent declarative `RuntimePolicy` manifest resource (`kind: "RuntimePolicy"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimePolicyResource {
    pub api_version: String,
    pub kind: String,
    pub metadata: ManifestMetadata,
    pub spec: RuntimePolicySpec,
}

impl Default for RuntimePolicyResource {
    fn default() -> Self {
        Self {
            api_version: MANIFEST_API_VERSION.to_string(),
            kind: RUNTIME_POLICY_KIND.to_string(),
            metadata: ManifestMetadata::default(),
            spec: RuntimePolicySpec::default(),
        }
    }
}

/// Alias matching the standalone `DispatchPolicy` specification payload.
pub type DispatchPolicySpec = ComputeAttachmentSpec;

impl ComputeAttachmentSpec {
    /// Returns a copy with embedded URL userinfo and raw secret refs scrubbed.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.k8s_api_endpoint = copy.k8s_api_endpoint.as_deref().map(redact_url_userinfo);
        copy.webhook_url = copy.webhook_url.as_deref().map(redact_url_userinfo);
        if let Some(tok_ref) = copy.k8s_bearer_token_secret_ref.as_deref() {
            let t = tok_ref.trim();
            if t.is_empty() {
                copy.k8s_bearer_token_secret_ref = None;
            } else if !t.starts_with("secret://") {
                copy.k8s_bearer_token_secret_ref =
                    Some("secret://compute/k8s-bearer-token".to_string());
            }
        }
        copy
    }
}

/// Independent declarative `DispatchPolicy` manifest resource (`kind: "DispatchPolicy"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DispatchPolicyResource {
    pub api_version: String,
    pub kind: String,
    pub metadata: ManifestMetadata,
    pub spec: ComputeAttachmentSpec,
}

impl Default for DispatchPolicyResource {
    fn default() -> Self {
        Self {
            api_version: MANIFEST_API_VERSION.to_string(),
            kind: DISPATCH_POLICY_KIND.to_string(),
            metadata: ManifestMetadata::default(),
            spec: ComputeAttachmentSpec::default(),
        }
    }
}

/// Polymorphic resource parsed from a single or multi-document (`---`) manifest stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestResource {
    Deployment(Box<PlatformManifestV1>),
    StorageProfile(Box<StorageProfileResource>),
    RuntimePolicy(Box<RuntimePolicyResource>),
    DispatchPolicy(Box<DispatchPolicyResource>),
    TenantQuota(Box<TenantQuotaResource>),
}

impl Serialize for ManifestResource {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Deployment(manifest) => manifest.serialize(serializer),
            Self::StorageProfile(resource) => resource.serialize(serializer),
            Self::RuntimePolicy(resource) => resource.serialize(serializer),
            Self::DispatchPolicy(resource) => resource.serialize(serializer),
            Self::TenantQuota(resource) => resource.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ManifestResource {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_yaml::Value::deserialize(deserializer)?;
        parse_manifest_resource_value(value).map_err(serde::de::Error::custom)
    }
}

fn redact_url_userinfo(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(scheme_end) = trimmed.find("://") {
        let after_scheme = &trimmed[scheme_end + 3..];
        let authority_end = after_scheme
            .find(['/', '?', '#'])
            .unwrap_or(after_scheme.len());
        let authority = &after_scheme[..authority_end];
        if let Some(at_idx) = authority.rfind('@') {
            return format!(
                "{}://[redacted]@{}",
                &trimmed[..scheme_end],
                &after_scheme[at_idx + 1..]
            );
        }
    }
    trimmed.to_string()
}

fn redact_storage_profile(profile: &mut StorageProfileManifestSpec) {
    if profile
        .secret_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none()
        && !profile.id.trim().is_empty()
    {
        profile.secret_ref = Some(format!("secret://profile/{}", profile.id.trim()));
    }
    profile.endpoint = profile.endpoint.as_deref().map(redact_url_userinfo);
    profile.public_base_url = profile.public_base_url.as_deref().map(redact_url_userinfo);
    profile.access_key_id = None;
    profile.secret_access_key = None;
}

fn to_yaml_value<T: Serialize>(value: &T, label: &str) -> CoreResult<String> {
    serde_yaml::to_string(value)
        .map_err(|err| CoreError::External(format!("failed to serialize {label} YAML: {err}")))
}

fn canonical_sha256_value<T: Serialize>(value: &T) -> CoreResult<String> {
    let canonical = serde_json::to_vec(value).map_err(|err| {
        CoreError::External(format!("failed computing manifest canonical JSON: {err}"))
    })?;
    Ok(hex::encode(Sha256::digest(&canonical)))
}

/// Validates that `api_version` matches a supported manifest schema version (`v1alpha1` or `v1alpha2`).
pub fn validate_api_version(api_version: &str) -> CoreResult<()> {
    let trimmed = api_version.trim();
    if trimmed != MANIFEST_API_VERSION && trimmed != MANIFEST_API_VERSION_V1ALPHA2 {
        return Err(CoreError::Validation(format!(
            "unsupported manifest api_version '{api_version}' (expected '{MANIFEST_API_VERSION}' or '{MANIFEST_API_VERSION_V1ALPHA2}')"
        )));
    }
    Ok(())
}

fn validate_expected_kind(kind: &str, expected: &str) -> CoreResult<()> {
    if kind.trim() != expected {
        return Err(CoreError::Validation(format!(
            "unsupported manifest kind '{}' (expected '{expected}')",
            kind
        )));
    }
    Ok(())
}

fn validate_non_empty_metadata_name(metadata: &ManifestMetadata, kind: &str) -> CoreResult<()> {
    if metadata.name.trim().is_empty() {
        return Err(CoreError::Validation(format!(
            "{kind} metadata.name must not be empty"
        )));
    }
    Ok(())
}

/// Validates compute / dispatch attachment configuration and endpoint SSRF safety.
pub fn validate_compute_attachment(
    compute: &ComputeAttachmentSpec,
    allow_private_endpoints: bool,
) -> CoreResult<()> {
    if compute.max_concurrent_jobs == 0 {
        return Err(CoreError::Validation(
            "spec.compute.max_concurrent_jobs must be greater than 0".into(),
        ));
    }

    match compute.topology.trim().to_ascii_lowercase().as_str() {
        "embedded" | "ecs" | "eks" | "remote_worker" | "split" | "all" => {}
        other => {
            return Err(CoreError::Validation(format!(
                "unsupported spec.compute.topology '{other}'"
            )));
        }
    }

    match compute.accel.trim().to_ascii_lowercase().as_str() {
        "auto" | "cpu" | "nvenc" | "qsv" | "vaapi" | "videotoolbox" | "none" | "libx264" => {}
        other => {
            return Err(CoreError::Validation(format!(
                "unsupported spec.compute.accel '{other}'"
            )));
        }
    }

    if let Some(uid) = compute.k8s_run_as_user {
        if uid == 0 {
            return Err(CoreError::Validation(
                "spec.compute.k8s_run_as_user must not be 0 (root UID is disallowed)".into(),
            ));
        }
    }
    if let Some(ref pem) = compute.k8s_ca_cert_pem {
        let trimmed = pem.trim();
        if !trimmed.is_empty() && !trimmed.contains("BEGIN CERTIFICATE") {
            return Err(CoreError::Validation(
                "spec.compute.k8s_ca_cert_pem must be a valid PEM certificate".into(),
            ));
        }
    }
    if let Some(ref secret_ref) = compute.k8s_bearer_token_secret_ref {
        let trimmed = secret_ref.trim();
        if !trimmed.is_empty() && (!trimmed.starts_with("secret://") || trimmed == "secret://") {
            return Err(CoreError::Validation(
                "spec.compute.k8s_bearer_token_secret_ref must start with 'secret://'".into(),
            ));
        }
    }
    if let Some(ref ns) = compute.k8s_namespace {
        let trimmed = ns.trim();
        if trimmed.is_empty()
            || trimmed.len() > 63
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(CoreError::Validation(
                "spec.compute.k8s_namespace must match ^[a-z0-9-]{1,63}$".into(),
            ));
        }
    }
    if let Some(ref lt) = compute.ecs_launch_type {
        let trimmed = lt.trim();
        if !trimmed.is_empty()
            && !trimmed.eq_ignore_ascii_case("FARGATE")
            && !trimmed.eq_ignore_ascii_case("EC2")
        {
            return Err(CoreError::Validation(format!(
                "unsupported spec.compute.ecs_launch_type '{trimmed}' (expected FARGATE or EC2)"
            )));
        }
    }
    if let Some(ref env_mode) = compute.webhook_envelope_mode {
        let trimmed = env_mode.trim().to_ascii_lowercase();
        if !trimmed.is_empty()
            && !matches!(trimmed.as_str(), "signed_job_token" | "signed_stateless")
        {
            return Err(CoreError::Validation(format!(
                "unsupported spec.compute.webhook_envelope_mode '{trimmed}'"
            )));
        }
    }

    let exec_norm = compute.worker_executor.trim().to_ascii_lowercase();
    let has_k8s_fields = compute.k8s_namespace.is_some()
        || compute.k8s_api_endpoint.is_some()
        || compute.k8s_ca_cert_pem.is_some()
        || compute.k8s_bearer_token_secret_ref.is_some()
        || compute.k8s_service_account.is_some()
        || !compute.k8s_env_from_secrets.is_empty()
        || !compute.k8s_env_from_configmaps.is_empty()
        || !compute.k8s_image_pull_secrets.is_empty();
    let has_ecs_fields = compute.ecs_cluster.is_some()
        || compute.ecs_task_definition.is_some()
        || compute.ecs_container_name.is_some()
        || !compute.ecs_subnets.is_empty()
        || !compute.ecs_security_groups.is_empty();
    let has_webhook_fields =
        compute.webhook_url.is_some() || compute.webhook_envelope_mode.is_some();

    if exec_norm != "kubernetes_job" && has_k8s_fields {
        return Err(CoreError::Validation(format!(
            "spec.compute cannot specify Kubernetes fields when worker_executor = '{}'",
            compute.worker_executor
        )));
    }
    if exec_norm != "ecs_task" && has_ecs_fields {
        return Err(CoreError::Validation(format!(
            "spec.compute cannot specify ECS fields when worker_executor = '{}'",
            compute.worker_executor
        )));
    }
    if exec_norm != "external_webhook" && has_webhook_fields {
        return Err(CoreError::Validation(format!(
            "spec.compute cannot specify webhook fields when worker_executor = '{}'",
            compute.worker_executor
        )));
    }

    match exec_norm.as_str() {
        "embedded" => Ok(()),
        "kubernetes_job" => {
            if compute
                .worker_image
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none()
            {
                return Err(CoreError::Validation(
                    "spec.compute.worker_image is required for worker_executor = 'kubernetes_job'"
                        .into(),
                ));
            }
            if let Some(ref ep) = compute.k8s_api_endpoint {
                let parsed_ep = validate_webhook_target_url(
                    "spec.compute.k8s_api_endpoint",
                    ep,
                    allow_private_endpoints,
                )?;
                let host_lower = parsed_ep.host.trim().to_ascii_lowercase();
                let is_loopback = crate::config::is_loopback_host(&host_lower);
                if !parsed_ep.is_https && !is_loopback {
                    return Err(CoreError::Validation(
                        "spec.compute.k8s_api_endpoint must use https:// for non-loopback hosts"
                            .into(),
                    ));
                }
                let is_local_or_incluster = is_loopback
                    || host_lower == "kubernetes.default.svc"
                    || host_lower == "kubernetes.default.svc.cluster.local";
                let is_remote_https = parsed_ep.is_https && !is_local_or_incluster;
                let has_ca_or_token = compute
                    .k8s_ca_cert_pem
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                    || compute
                        .k8s_bearer_token_secret_ref
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty());
                if is_remote_https && !has_ca_or_token {
                    return Err(CoreError::Validation(
                        "remote HTTPS spec.compute.k8s_api_endpoint requires k8s_ca_cert_pem or k8s_bearer_token_secret_ref".into(),
                    ));
                }
            }
            Ok(())
        }
        "ecs_task" => {
            if compute
                .ecs_cluster
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none()
                || compute
                    .ecs_task_definition
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
            {
                return Err(CoreError::Validation(
                    "spec.compute.ecs_cluster and ecs_task_definition are required for worker_executor = 'ecs_task'"
                        .into(),
                ));
            }
            if compute
                .ecs_launch_type
                .as_deref()
                .is_some_and(|lt| lt.trim().eq_ignore_ascii_case("FARGATE"))
                && compute.ecs_subnets.is_empty()
            {
                return Err(CoreError::Validation(
                    "spec.compute.ecs_subnets must not be empty when ecs_launch_type = 'FARGATE'"
                        .into(),
                ));
            }
            Ok(())
        }
        "external_webhook" => {
            let url = compute
                .webhook_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(
                        "spec.compute.webhook_url is required for worker_executor = 'external_webhook'"
                            .into(),
                    )
                })?;
            let parsed_wh = validate_webhook_target_url(
                "spec.compute.webhook_url",
                url,
                allow_private_endpoints,
            )?;
            if !parsed_wh.is_https && !crate::config::is_loopback_host(&parsed_wh.host) {
                return Err(CoreError::Validation(
                    "spec.compute.webhook_url must use https:// for non-loopback hosts".into(),
                ));
            }
            Ok(())
        }
        other => Err(CoreError::Validation(format!(
            "unsupported spec.compute.worker_executor '{other}'"
        ))),
    }
}

/// Validates metadata store attachment settings.
pub fn validate_metadata_store_attachment(meta: &MetadataStoreAttachmentSpec) -> CoreResult<()> {
    match meta.provider.trim().to_ascii_lowercase().as_str() {
        "sqlite" | "postgres" | "postgresql" => {}
        other => {
            return Err(CoreError::Validation(format!(
                "unsupported spec.metadata_store.provider '{other}'"
            )));
        }
    }
    if meta.max_connections == 0 {
        return Err(CoreError::Validation(
            "spec.metadata_store.max_connections must be greater than 0".into(),
        ));
    }
    if let Some(ref replica) = meta.read_replica_url_secret {
        if replica.trim().is_empty() {
            return Err(CoreError::Validation(
                "spec.metadata_store.read_replica_url_secret must not be empty when set".into(),
            ));
        }
    }
    Ok(())
}

/// Validates job queue attachment settings and SSRF safety of any configured endpoint.
pub fn validate_job_queue_attachment(
    jq: &JobQueueAttachmentSpec,
    allow_private_endpoints: bool,
) -> CoreResult<()> {
    let provider = jq.provider.trim().to_ascii_lowercase();
    if !matches!(
        provider.as_str(),
        "sql_poll" | "redis_streams" | "http_bridge"
    ) {
        return Err(CoreError::Validation(format!(
            "unsupported spec.job_queue.provider '{provider}'"
        )));
    }
    if jq.visibility_secs == 0 {
        return Err(CoreError::Validation(
            "spec.job_queue.visibility_secs must be greater than 0".into(),
        ));
    }
    if let Some(ref name) = jq.queue_name {
        if name.trim().is_empty() {
            return Err(CoreError::Validation(
                "spec.job_queue.queue_name must not be empty when set".into(),
            ));
        }
    }
    if let Some(ref dlq) = jq.dlq_name {
        if dlq.trim().is_empty() {
            return Err(CoreError::Validation(
                "spec.job_queue.dlq_name must not be empty when set".into(),
            ));
        }
    }
    if let Some(ref ep) = jq.endpoint {
        let ep_t = ep.trim();
        if !ep_t.is_empty() {
            let lower = ep_t.to_ascii_lowercase();
            if lower.starts_with("redis://") || lower.starts_with("rediss://") {
                if !allow_private_endpoints && lower.starts_with("redis://") {
                    return Err(CoreError::Validation(
                        "spec.job_queue.endpoint must use rediss:// when private endpoints are disallowed"
                            .into(),
                    ));
                }
            } else {
                validate_webhook_target_url(
                    "spec.job_queue.endpoint",
                    ep_t,
                    allow_private_endpoints,
                )?;
            }
        }
    }
    Ok(())
}

/// Validates KMS / secrets attachment settings.
pub fn validate_secrets_kms_attachment(kms: &SecretsKmsAttachmentSpec) -> CoreResult<()> {
    match kms.provider.trim().to_ascii_lowercase().as_str() {
        "local_aead" | "local" | "vault_transit" | "aws_kms" => {}
        other => {
            return Err(CoreError::Validation(format!(
                "unsupported spec.secrets_kms.provider '{other}'"
            )));
        }
    }
    if let Some(ref key_ref) = kms.key_ref {
        if key_ref.trim().is_empty() {
            return Err(CoreError::Validation(
                "spec.secrets_kms.key_ref must not be empty when set".into(),
            ));
        }
    }
    Ok(())
}

/// Validates upload/deletion retention policy bounds.
pub fn validate_retention_policy(ret: &RetentionPolicySpec) -> CoreResult<()> {
    if ret.upload_retention_secs < 60 {
        return Err(CoreError::Validation(
            "spec.retention.upload_retention_secs must be at least 60 seconds".into(),
        ));
    }
    if ret.recommended_chunk_bytes < 1024 * 1024 {
        return Err(CoreError::Validation(
            "spec.retention.recommended_chunk_bytes must be at least 1 MiB".into(),
        ));
    }
    if ret.deletion_batch_size == 0 {
        return Err(CoreError::Validation(
            "spec.retention.deletion_batch_size must be greater than 0".into(),
        ));
    }
    Ok(())
}

/// Validates observability scrape interval and socket listen addresses.
pub fn validate_observability_spec(obs: &ObservabilitySpec) -> CoreResult<()> {
    if obs.prometheus_enabled && obs.scrape_interval.trim().is_empty() {
        return Err(CoreError::Validation(
            "spec.observability.scrape_interval must not be empty when prometheus_enabled is true"
                .into(),
        ));
    }
    if let Some(ref addr) = obs.worker_metrics_listen_addr {
        let trimmed = addr.trim();
        if trimmed.is_empty() || trimmed.parse::<std::net::SocketAddr>().is_err() {
            return Err(CoreError::Validation(format!(
                "spec.observability.worker_metrics_listen_addr must be a valid host:port socket address, got '{trimmed}'"
            )));
        }
    }
    Ok(())
}

/// Validates authentication / IdP attachment configuration and OIDC JWKS SSRF safety.
pub fn validate_auth_idp_attachment(
    auth_idp: &AuthIdpAttachmentSpec,
    allow_private_endpoints: bool,
) -> CoreResult<()> {
    match auth_idp.mode.trim().to_ascii_lowercase().as_str() {
        "disabled" | "api_key" | "jwt" => Ok(()),
        "oidc" => {
            let jwks = auth_idp
                .jwks_uri
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(
                        "spec.auth_idp.jwks_uri is required when auth_idp.mode = 'oidc'".into(),
                    )
                })?;
            validate_https_or_loopback_url(
                "spec.auth_idp.jwks_uri",
                jwks,
                allow_private_endpoints,
            )?;
            Ok(())
        }
        other => Err(CoreError::Validation(format!(
            "unsupported spec.auth_idp.mode '{other}'"
        ))),
    }
}

/// Validates media transcoding/packaging default policy settings against built-in profiles.
pub fn validate_media_defaults(media: &MediaDefaultsSpec) -> CoreResult<()> {
    validate_media_defaults_with_custom(media, &[])
}

/// Validates media defaults allowing both built-in profiles and statically configured custom profiles.
pub fn validate_media_defaults_with_custom(
    media: &MediaDefaultsSpec,
    custom_profile_names: &[String],
) -> CoreResult<()> {
    crate::validate_encode_preset(&media.encode_preset)?;
    crate::validate_max_fps(media.max_fps)?;
    if media.distributed_split_min_secs == 0 {
        return Err(CoreError::Validation(
            "spec.media_defaults.distributed_split_min_secs must be at least 1".into(),
        ));
    }
    if media.segment_duration_secs == 0 || media.segment_duration_secs > 60 {
        return Err(CoreError::Validation(format!(
            "spec.media_defaults.segment_duration_secs ({}) must be between 1 and 60 seconds",
            media.segment_duration_secs
        )));
    }
    if media.gop_size == 0 {
        return Err(CoreError::Validation(
            "spec.media_defaults.gop_size must be greater than 0".into(),
        ));
    }
    if media.profiles.is_empty() {
        return Err(CoreError::Validation(
            "spec.media_defaults.profiles must contain at least one ABR profile".into(),
        ));
    }
    let builtins = crate::built_in_profiles();
    for raw in &media.profiles {
        let name = raw.trim();
        if name.is_empty() {
            return Err(CoreError::Validation(
                "spec.media_defaults.profiles must not contain empty entries".into(),
            ));
        }
        let known_builtin = builtins.iter().any(|p| p.name == name);
        let known_custom = custom_profile_names.iter().any(|c| c == name);
        if !known_builtin && !known_custom {
            return Err(CoreError::Validation(format!(
                "unsupported transcoder profile '{name}' (not a built-in profile or configured custom profile)"
            )));
        }
    }
    match media.encryption_mode.trim().to_ascii_lowercase().as_str() {
        "none" | "aes128" | "aes-128" => Ok(()),
        "cenc_clear_key" => Err(CoreError::Validation(
            "spec.media_defaults.encryption_mode 'cenc_clear_key' is not yet implemented; use 'aes128' or 'none'"
                .into(),
        )),
        other => Err(CoreError::Validation(format!(
            "unsupported spec.media_defaults.encryption_mode '{other}'"
        ))),
    }
}

/// Validates runtime edge/CDN delivery and signed URL TTL controls.
pub fn validate_edge_delivery_policy(edge: &EdgeDeliveryPolicySpec) -> CoreResult<()> {
    if !(15..=3600).contains(&edge.signed_url_ttl_secs) {
        return Err(CoreError::Validation(format!(
            "spec.edge_delivery.signed_url_ttl_secs ({}) must be between 15 and 3600 seconds",
            edge.signed_url_ttl_secs
        )));
    }
    if edge.cloudfront_prefix_bucket_secs > 600 {
        return Err(CoreError::Validation(format!(
            "spec.edge_delivery.cloudfront_prefix_bucket_secs ({}) must not exceed 600 seconds",
            edge.cloudfront_prefix_bucket_secs
        )));
    }
    if let Some(ref mode) = edge.edge_signing_mode {
        let trimmed = mode.trim();
        if !trimmed.is_empty() {
            trimmed.parse::<crate::EdgeSigningMode>()?;
        }
    }
    Ok(())
}

/// Validates ABR player policy settings.
pub fn validate_abr_player_policy(abr: &AbrPlayerPolicySpec) -> CoreResult<()> {
    match abr.strategy.trim().to_ascii_lowercase().as_str() {
        "youtube_balanced"
        | "low_latency"
        | "quality_first"
        | "conservative"
        | "bandwidth_conservative" => {}
        other => {
            return Err(CoreError::Validation(format!(
                "unsupported spec.abr_player.strategy '{other}'"
            )));
        }
    }
    if abr.min_payload_sample_bytes == 0 {
        return Err(CoreError::Validation(
            "spec.abr_player.min_payload_sample_bytes must be greater than 0".into(),
        ));
    }
    if abr.default_bandwidth_bps < 50_000 || abr.default_bandwidth_bps > 500_000_000 {
        return Err(CoreError::Validation(
            "spec.abr_player.default_bandwidth_bps must be between 50000 and 500000000".into(),
        ));
    }
    if abr.min_buffer_secs > abr.max_buffer_secs {
        return Err(CoreError::Validation(
            "spec.abr_player.min_buffer_secs must not exceed max_buffer_secs".into(),
        ));
    }
    Ok(())
}

/// Validates optional `PlaybackPlaneSpec` bounds.
pub fn validate_playback_plane(playback: &PlaybackPlaneSpec) -> CoreResult<()> {
    if playback.streams_rate_limit_burst == Some(0) {
        return Err(CoreError::Validation(
            "spec.playback_plane.streams_rate_limit_burst must be greater than 0".into(),
        ));
    }
    Ok(())
}

fn effective_auth_idp<'a>(
    auth_idp: &'a AuthIdpAttachmentSpec,
    playback_plane: Option<&PlaybackPlaneSpec>,
) -> std::borrow::Cow<'a, AuthIdpAttachmentSpec> {
    if let Some(mode) = playback_plane.and_then(|pp| pp.auth_mode) {
        let mut merged = auth_idp.clone();
        merged.mode = mode.as_str().to_string();
        std::borrow::Cow::Owned(merged)
    } else {
        std::borrow::Cow::Borrowed(auth_idp)
    }
}

/// Validates optional `DistributedTranscodeSpec` bounds.
pub fn validate_distributed_transcode(distributed: &DistributedTranscodeSpec) -> CoreResult<()> {
    if distributed.split_min_secs == Some(0) {
        return Err(CoreError::Validation(
            "spec.distributed_transcode.split_min_secs must be at least 1".into(),
        ));
    }
    Ok(())
}

/// Validates a batch of `TenantQuotaSpec` declarations for field bounds and unique `tenant_id`s.
pub fn validate_tenant_quotas_batch<'a>(
    quotas: impl Iterator<Item = &'a TenantQuotaSpec>,
) -> CoreResult<()> {
    let mut seen_tenants = HashSet::new();
    for quota in quotas {
        quota.validate()?;
        let tid = crate::validate_tenant_quota_id(&quota.tenant_id)?;
        if !seen_tenants.insert(tid.clone()) {
            return Err(CoreError::Validation(format!(
                "duplicate tenant quota for tenant_id '{tid}' in manifest"
            )));
        }
    }
    Ok(())
}

/// Normalizes and validates optional storage profile delivery/upload overrides (`upload_mode`,
/// `edge_delivery`, and `signed_url_ttl_secs`). Empty strings normalize to `None`.
pub fn normalize_profile_delivery_options(
    profile_id: &str,
    upload_mode: Option<&str>,
    edge_delivery: Option<&str>,
    signed_url_ttl_secs: Option<u64>,
) -> CoreResult<(Option<String>, Option<String>, Option<u64>)> {
    let norm_upload = match upload_mode.map(str::trim).filter(|s| !s.is_empty()) {
        Some(um) => {
            let norm = um.to_ascii_lowercase();
            if !matches!(
                norm.as_str(),
                "direct_presigned" | "multipart_presigned" | "proxy"
            ) {
                return Err(CoreError::Validation(format!(
                    "unsupported upload_mode '{um}' on storage profile '{profile_id}'"
                )));
            }
            Some(norm)
        }
        None => None,
    };
    let norm_edge = match edge_delivery.map(str::trim).filter(|s| !s.is_empty()) {
        Some(ed) => {
            let norm = ed.to_ascii_lowercase();
            if !matches!(norm.as_str(), "auto" | "presigned" | "public_url" | "proxy") {
                return Err(CoreError::Validation(format!(
                    "unsupported edge_delivery '{ed}' on storage profile '{profile_id}'"
                )));
            }
            Some(norm)
        }
        None => None,
    };
    if let Some(ttl) = signed_url_ttl_secs {
        if !(15..=3600).contains(&ttl) {
            return Err(CoreError::Validation(format!(
                "signed_url_ttl_secs ({ttl}) on storage profile '{profile_id}' must be between 15 and 3600"
            )));
        }
    }
    Ok((norm_upload, norm_edge, signed_url_ttl_secs))
}

/// Validates a single declarative storage profile specification and its endpoint URLs.
pub fn validate_storage_profile(
    profile: &StorageProfileManifestSpec,
    allow_private_endpoints: bool,
    known_profile_ids: &[&str],
) -> CoreResult<Vec<String>> {
    let mut warnings = Vec::new();
    let id = profile.id.trim().to_ascii_lowercase();
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
    {
        return Err(CoreError::Validation(format!(
            "storage profile id '{}' must match ^[a-z0-9-_]{{1,64}}$",
            profile.id.trim()
        )));
    }
    let provider = profile.provider.trim().to_ascii_lowercase();
    if !matches!(provider.as_str(), "local" | "s3" | "r2" | "azblob" | "gcs") {
        return Err(CoreError::Validation(format!(
            "unsupported storage profile provider '{provider}' on '{id}'"
        )));
    }
    if let Some(ref raw_secret) = profile.secret_access_key {
        if raw_secret
            .trim()
            .to_ascii_lowercase()
            .starts_with("secret://")
        {
            return Err(CoreError::Validation(format!(
                "storage profile '{id}' placed a secret reference inside secret_access_key; use secret_ref for references"
            )));
        }
    }
    if let Some(ref sref) = profile.secret_ref {
        let trimmed_ref = sref.trim();
        let lower_ref = trimmed_ref.to_ascii_lowercase();
        if !lower_ref.starts_with("secret://") || trimmed_ref == "secret://" {
            return Err(CoreError::Validation(format!(
                "invalid secret_ref '{trimmed_ref}' on storage profile '{id}' (must start with 'secret://')"
            )));
        }
        if lower_ref.contains(&format!("secret://profile/{id}/self"))
            || lower_ref
                .strip_prefix("secret://profile/")
                .is_some_and(|target| {
                    let normalized_target = target.trim().to_ascii_lowercase();
                    normalized_target != id
                        && !known_profile_ids
                            .iter()
                            .any(|known| known.trim().eq_ignore_ascii_case(&normalized_target))
                })
        {
            warnings.push(format!(
                "storage profile '{id}' references external secret_ref '{trimmed_ref}' (resolved from existing DB/KMS store)"
            ));
        }
    }
    if let Some(ref ep) = profile.endpoint {
        let ep_t = ep.trim();
        if !ep_t.is_empty() {
            validate_webhook_target_url(
                &format!("storage_profiles[{id}].endpoint"),
                ep_t,
                allow_private_endpoints,
            )?;
        }
    }
    if let Some(ref public_base_url) = profile.public_base_url {
        let pub_t = public_base_url.trim();
        if !pub_t.is_empty() {
            validate_webhook_target_url(
                &format!("storage_profiles[{id}].public_base_url"),
                pub_t,
                allow_private_endpoints,
            )?;
        }
    }
    let _ = normalize_profile_delivery_options(
        &id,
        profile.upload_mode.as_deref(),
        profile.edge_delivery.as_deref(),
        profile.signed_url_ttl_secs,
    )?;
    Ok(warnings)
}

/// Validates a slice of storage profile specifications for uniqueness, default-scope conflicts,
/// secret references, and SSRF URL safety.
pub fn validate_storage_profiles(
    profiles: &[&StorageProfileManifestSpec],
    allow_private_endpoints: bool,
) -> CoreResult<Vec<String>> {
    validate_storage_profiles_batch(profiles.iter().copied(), allow_private_endpoints)
}

fn validate_storage_profiles_batch<'a>(
    profiles: impl Iterator<Item = &'a StorageProfileManifestSpec> + Clone,
    allow_private_endpoints: bool,
) -> CoreResult<Vec<String>> {
    let known_ids: Vec<String> = profiles
        .clone()
        .map(|p| p.id.trim().to_ascii_lowercase())
        .collect();
    let known_id_refs: Vec<&str> = known_ids.iter().map(String::as_str).collect();
    let mut warnings = Vec::new();
    let mut seen_ids = HashSet::new();
    let mut default_scopes: HashSet<Option<String>> = HashSet::new();

    for profile in profiles {
        let id = profile.id.trim().to_ascii_lowercase();
        let mut profile_warnings =
            validate_storage_profile(profile, allow_private_endpoints, &known_id_refs)?;
        warnings.append(&mut profile_warnings);

        if !seen_ids.insert(id.clone()) {
            return Err(CoreError::Validation(format!(
                "duplicate storage profile id '{id}' in manifest"
            )));
        }
        if profile.enabled && profile.is_default_upload {
            let scope_key = profile
                .tenant_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
            if !default_scopes.insert(scope_key.clone()) {
                return Err(CoreError::Validation(format!(
                    "conflicting is_default_upload = true storage profiles in scope {:?}",
                    scope_key
                )));
            }
        }
    }
    Ok(warnings)
}

impl StorageProfileResource {
    /// Returns a copy with plaintext credentials scrubbed and canonical `secret://profile/<id>` set.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        redact_storage_profile(&mut copy.spec);
        copy
    }

    /// Serializes this resource cleanly as YAML.
    pub fn to_yaml(&self) -> CoreResult<String> {
        to_yaml_value(self, "storage profile resource")
    }

    fn validate_envelope(&self) -> CoreResult<()> {
        validate_api_version(&self.api_version)?;
        validate_expected_kind(&self.kind, STORAGE_PROFILE_KIND)?;
        validate_non_empty_metadata_name(&self.metadata, STORAGE_PROFILE_KIND)
    }

    /// Validates schema version, kind, `metadata.name`, storage profile fields, and SSRF URL safety.
    pub fn validate(&self, allow_private_endpoints: bool) -> CoreResult<Vec<String>> {
        self.validate_envelope()?;
        let known_id = self.spec.id.trim().to_ascii_lowercase();
        validate_storage_profile(&self.spec, allow_private_endpoints, &[known_id.as_str()])
    }
}

impl RuntimePolicyResource {
    /// Returns a redacted copy of this resource with v1alpha1/v1alpha2 mirrors synchronized.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.spec.auth_idp = copy.spec.auth_idp.redacted();
        sync_v1alpha2_runtime_mirrors(
            &mut copy.spec.auth_idp,
            &mut copy.spec.abr_player,
            &mut copy.spec.media_defaults,
            copy.spec.playback_plane.as_ref(),
            copy.spec.distributed_transcode.as_ref(),
        );
        copy
    }

    /// Serializes this resource cleanly as YAML.
    pub fn to_yaml(&self) -> CoreResult<String> {
        to_yaml_value(self, "runtime policy resource")
    }

    /// Validates schema version, kind, `metadata.name`, IdP config, and media defaults.
    pub fn validate(&self, allow_private_endpoints: bool) -> CoreResult<Vec<String>> {
        self.validate_with_custom_profiles(allow_private_endpoints, &[])
    }

    /// Validates runtime policy allowing statically configured custom ABR profiles.
    pub fn validate_with_custom_profiles(
        &self,
        allow_private_endpoints: bool,
        custom_profile_names: &[String],
    ) -> CoreResult<Vec<String>> {
        validate_api_version(&self.api_version)?;
        validate_expected_kind(&self.kind, RUNTIME_POLICY_KIND)?;
        validate_non_empty_metadata_name(&self.metadata, RUNTIME_POLICY_KIND)?;
        if let Some(ref playback) = self.spec.playback_plane {
            validate_playback_plane(playback)?;
        }
        validate_auth_idp_attachment(
            effective_auth_idp(&self.spec.auth_idp, self.spec.playback_plane.as_ref()).as_ref(),
            allow_private_endpoints,
        )?;
        validate_media_defaults_with_custom(&self.spec.media_defaults, custom_profile_names)?;
        validate_retention_policy(&self.spec.retention)?;
        validate_observability_spec(&self.spec.observability)?;
        validate_abr_player_policy(&self.spec.abr_player)?;
        validate_edge_delivery_policy(&self.spec.edge_delivery)?;
        crate::config::validate_csp_values(
            "spec.security.embed_frame_ancestors",
            &self.spec.security.embed_frame_ancestors,
        )?;
        crate::config::validate_csp_values(
            "spec.security.csp_extra_media_origins",
            &self.spec.security.csp_extra_media_origins,
        )?;
        if let Some(ref distributed) = self.spec.distributed_transcode {
            validate_distributed_transcode(distributed)?;
        }
        Ok(Vec::new())
    }
}

impl DispatchPolicyResource {
    /// Returns a redacted copy of this resource.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.spec = copy.spec.redacted();
        copy
    }

    /// Serializes this resource cleanly as YAML.
    pub fn to_yaml(&self) -> CoreResult<String> {
        to_yaml_value(self, "dispatch policy resource")
    }

    /// Validates schema version, kind, `metadata.name`, compute executor config, and SSRF URL safety.
    pub fn validate(&self, allow_private_endpoints: bool) -> CoreResult<Vec<String>> {
        validate_api_version(&self.api_version)?;
        validate_expected_kind(&self.kind, DISPATCH_POLICY_KIND)?;
        validate_non_empty_metadata_name(&self.metadata, DISPATCH_POLICY_KIND)?;
        validate_compute_attachment(&self.spec, allow_private_endpoints)?;
        Ok(Vec::new())
    }
}

impl TenantQuotaResource {
    /// Returns a redacted copy of this resource.
    pub fn redacted(&self) -> Self {
        self.clone()
    }

    /// Serializes this resource cleanly as YAML.
    pub fn to_yaml(&self) -> CoreResult<String> {
        to_yaml_value(self, "tenant quota resource")
    }

    /// Validates schema version, kind, `metadata.name`, `tenant_id`, and quota numeric bounds.
    pub fn validate(&self, _allow_private_endpoints: bool) -> CoreResult<Vec<String>> {
        validate_api_version(&self.api_version)?;
        validate_expected_kind(&self.kind, TENANT_QUOTA_KIND)?;
        validate_non_empty_metadata_name(&self.metadata, TENANT_QUOTA_KIND)?;
        self.spec.validate()?;
        Ok(Vec::new())
    }
}

/// Deterministic topological apply order across polymorphic [`ManifestResource`] variants.
pub fn resource_sort_rank(resource: &ManifestResource) -> u8 {
    match resource {
        ManifestResource::StorageProfile(_) => 0,
        ManifestResource::RuntimePolicy(_) => 1,
        ManifestResource::DispatchPolicy(_) => 2,
        ManifestResource::TenantQuota(_) => 3,
        ManifestResource::Deployment(_) => 4,
    }
}

impl ManifestResource {
    /// Returns the `api_version` of this resource.
    pub fn api_version(&self) -> &str {
        match self {
            Self::Deployment(m) => &m.api_version,
            Self::StorageProfile(r) => &r.api_version,
            Self::RuntimePolicy(r) => &r.api_version,
            Self::DispatchPolicy(r) => &r.api_version,
            Self::TenantQuota(r) => &r.api_version,
        }
    }

    /// Returns the `kind` discriminator of this resource.
    pub fn kind(&self) -> &str {
        match self {
            Self::Deployment(m) => &m.kind,
            Self::StorageProfile(r) => &r.kind,
            Self::RuntimePolicy(r) => &r.kind,
            Self::DispatchPolicy(r) => &r.kind,
            Self::TenantQuota(r) => &r.kind,
        }
    }

    /// Returns the `metadata` block of this resource.
    pub fn metadata(&self) -> &ManifestMetadata {
        match self {
            Self::Deployment(m) => &m.metadata,
            Self::StorageProfile(r) => &r.metadata,
            Self::RuntimePolicy(r) => &r.metadata,
            Self::DispatchPolicy(r) => &r.metadata,
            Self::TenantQuota(r) => &r.metadata,
        }
    }

    /// Returns a redacted copy with plaintext secrets stripped and canonical secret refs preserved/set.
    pub fn redacted(&self) -> Self {
        match self {
            Self::Deployment(m) => Self::Deployment(Box::new(m.redacted())),
            Self::StorageProfile(r) => Self::StorageProfile(Box::new(r.redacted())),
            Self::RuntimePolicy(r) => Self::RuntimePolicy(Box::new(r.redacted())),
            Self::DispatchPolicy(r) => Self::DispatchPolicy(Box::new(r.redacted())),
            Self::TenantQuota(r) => Self::TenantQuota(Box::new(r.redacted())),
        }
    }

    /// Serializes this resource cleanly as YAML.
    pub fn to_yaml(&self) -> CoreResult<String> {
        to_yaml_value(self, "manifest resource")
    }

    /// Computes a deterministic SHA-256 checksum over the canonical redacted resource JSON.
    pub fn canonical_sha256(&self) -> CoreResult<String> {
        canonical_sha256_value(&self.redacted())
    }

    /// Validates this resource against schema, field constraints, and SSRF URL safety.
    pub fn validate(&self, allow_private_endpoints: bool) -> CoreResult<Vec<String>> {
        self.validate_with_custom_profiles(allow_private_endpoints, &[])
    }

    /// Validates this resource allowing statically configured custom ABR profiles.
    pub fn validate_with_custom_profiles(
        &self,
        allow_private_endpoints: bool,
        custom_profile_names: &[String],
    ) -> CoreResult<Vec<String>> {
        match self {
            Self::Deployment(m) => {
                m.validate_with_custom_profiles(allow_private_endpoints, custom_profile_names)
            }
            Self::StorageProfile(r) => r.validate(allow_private_endpoints),
            Self::RuntimePolicy(r) => {
                r.validate_with_custom_profiles(allow_private_endpoints, custom_profile_names)
            }
            Self::DispatchPolicy(r) => r.validate(allow_private_endpoints),
            Self::TenantQuota(r) => r.validate(allow_private_endpoints),
        }
    }
}

fn yaml_submap<'a>(m: &'a serde_yaml::Mapping, key: &str) -> Option<&'a serde_yaml::Mapping> {
    m.get(serde_yaml::Value::String(key.into()))
        .and_then(serde_yaml::Value::as_mapping)
}

fn detect_manifest_conflicts_in_value(value: &serde_yaml::Value) -> CoreResult<()> {
    let Some(root) = value.as_mapping() else {
        return Ok(());
    };
    let Some(spec) = root
        .get(serde_yaml::Value::String("spec".into()))
        .and_then(serde_yaml::Value::as_mapping)
    else {
        return Ok(());
    };
    if let (Some(auth_idp), Some(playback)) = (
        yaml_submap(spec, "auth_idp"),
        yaml_submap(spec, "playback_plane"),
    ) {
        if let (Some(a_mode), Some(p_mode)) = (
            auth_idp
                .get(serde_yaml::Value::String("mode".into()))
                .and_then(serde_yaml::Value::as_str),
            playback
                .get(serde_yaml::Value::String("auth_mode".into()))
                .and_then(serde_yaml::Value::as_str),
        ) {
            if !a_mode.trim().eq_ignore_ascii_case(p_mode.trim()) {
                return Err(CoreError::Validation(format!(
                    "conflicting v1alpha1 spec.auth_idp.mode ('{a_mode}') and v1alpha2 spec.playback_plane.auth_mode ('{p_mode}')"
                )));
            }
        }
    }
    if let (Some(abr), Some(playback)) = (
        yaml_submap(spec, "abr_player"),
        yaml_submap(spec, "playback_plane"),
    ) {
        if let (Some(a_cookie), Some(p_cookie)) = (
            abr.get(serde_yaml::Value::String("cookie_enabled".into()))
                .and_then(serde_yaml::Value::as_bool),
            playback
                .get(serde_yaml::Value::String("cookie_enabled".into()))
                .and_then(serde_yaml::Value::as_bool),
        ) {
            if a_cookie != p_cookie {
                return Err(CoreError::Validation(
                    "conflicting v1alpha1 spec.abr_player.cookie_enabled and v1alpha2 spec.playback_plane.cookie_enabled"
                        .into(),
                ));
            }
        }
        if let (Some(direct), Some(suppress)) = (
            abr.get(serde_yaml::Value::String("direct_segment_uris".into()))
                .and_then(serde_yaml::Value::as_bool),
            playback
                .get(serde_yaml::Value::String(
                    "suppress_unsigned_direct_urls".into(),
                ))
                .and_then(serde_yaml::Value::as_bool),
        ) {
            if direct == suppress {
                return Err(CoreError::Validation(
                    "conflicting v1alpha1 spec.abr_player.direct_segment_uris and v1alpha2 spec.playback_plane.suppress_unsigned_direct_urls"
                        .into(),
                ));
            }
        }
    }
    if let (Some(media), Some(dist)) = (
        yaml_submap(spec, "media_defaults"),
        yaml_submap(spec, "distributed_transcode"),
    ) {
        if let (Some(m_en), Some(d_en)) = (
            media
                .get(serde_yaml::Value::String("distributed_chunking".into()))
                .and_then(serde_yaml::Value::as_bool),
            dist.get(serde_yaml::Value::String("enabled".into()))
                .and_then(serde_yaml::Value::as_bool),
        ) {
            if m_en != d_en {
                return Err(CoreError::Validation(
                    "conflicting v1alpha1 spec.media_defaults.distributed_chunking and v1alpha2 spec.distributed_transcode.enabled"
                        .into(),
                ));
            }
        }
        if let (Some(m_secs), Some(d_secs)) = (
            media
                .get(serde_yaml::Value::String(
                    "distributed_split_min_secs".into(),
                ))
                .and_then(serde_yaml::Value::as_u64),
            dist.get(serde_yaml::Value::String("split_min_secs".into()))
                .and_then(serde_yaml::Value::as_u64),
        ) {
            if m_secs != d_secs {
                return Err(CoreError::Validation(
                    "conflicting v1alpha1 spec.media_defaults.distributed_split_min_secs and v1alpha2 spec.distributed_transcode.split_min_secs"
                        .into(),
                ));
            }
        }
    }
    Ok(())
}

fn parse_manifest_resource_value(value: serde_yaml::Value) -> CoreResult<ManifestResource> {
    detect_manifest_conflicts_in_value(&value)?;
    let mapping = value.as_mapping().ok_or_else(|| {
        CoreError::Validation("manifest resource document must be a YAML/JSON mapping".into())
    })?;

    let api_version = mapping
        .get(serde_yaml::Value::String("api_version".into()))
        .and_then(serde_yaml::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::Validation("manifest document missing required 'api_version' field".into())
        })?;
    validate_api_version(api_version)?;

    let kind = mapping
        .get(serde_yaml::Value::String("kind".into()))
        .and_then(serde_yaml::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::Validation("manifest document missing required 'kind' field".into())
        })?;

    match kind {
        MANIFEST_KIND => {
            let mut doc: PlatformManifestV1 = serde_yaml::from_value(value).map_err(|err| {
                CoreError::Validation(format!(
                    "failed to parse {MANIFEST_KIND} manifest resource: {err}"
                ))
            })?;
            sync_v1alpha2_runtime_mirrors(
                &mut doc.spec.auth_idp,
                &mut doc.spec.abr_player,
                &mut doc.spec.media_defaults,
                doc.spec.playback_plane.as_ref(),
                doc.spec.distributed_transcode.as_ref(),
            );
            Ok(ManifestResource::Deployment(Box::new(doc)))
        }
        STORAGE_PROFILE_KIND => {
            let doc: StorageProfileResource = serde_yaml::from_value(value).map_err(|err| {
                CoreError::Validation(format!(
                    "failed to parse {STORAGE_PROFILE_KIND} manifest resource: {err}"
                ))
            })?;
            Ok(ManifestResource::StorageProfile(Box::new(doc)))
        }
        RUNTIME_POLICY_KIND => {
            let mut doc: RuntimePolicyResource = serde_yaml::from_value(value).map_err(|err| {
                CoreError::Validation(format!(
                    "failed to parse {RUNTIME_POLICY_KIND} manifest resource: {err}"
                ))
            })?;
            sync_v1alpha2_runtime_mirrors(
                &mut doc.spec.auth_idp,
                &mut doc.spec.abr_player,
                &mut doc.spec.media_defaults,
                doc.spec.playback_plane.as_ref(),
                doc.spec.distributed_transcode.as_ref(),
            );
            Ok(ManifestResource::RuntimePolicy(Box::new(doc)))
        }
        DISPATCH_POLICY_KIND => {
            let doc: DispatchPolicyResource = serde_yaml::from_value(value).map_err(|err| {
                CoreError::Validation(format!(
                    "failed to parse {DISPATCH_POLICY_KIND} manifest resource: {err}"
                ))
            })?;
            Ok(ManifestResource::DispatchPolicy(Box::new(doc)))
        }
        TENANT_QUOTA_KIND => {
            let doc: TenantQuotaResource = serde_yaml::from_value(value).map_err(|err| {
                CoreError::Validation(format!(
                    "failed to parse {TENANT_QUOTA_KIND} manifest resource: {err}"
                ))
            })?;
            Ok(ManifestResource::TenantQuota(Box::new(doc)))
        }
        other => Err(CoreError::Validation(format!(
            "unsupported manifest kind '{other}'"
        ))),
    }
}

/// Parses a single-document YAML/JSON, multi-document (`---`) YAML stream, or JSON array of
/// modular manifest resources (`DeploymentManifest`, `StorageProfile`, `RuntimePolicy`, `DispatchPolicy`).
pub fn parse_manifest_stream(raw: &str) -> CoreResult<Vec<ManifestResource>> {
    let trimmed = raw.trim_start_matches('\u{feff}').trim();
    if trimmed.is_empty() {
        return Err(CoreError::Validation(
            "manifest stream must not be empty".into(),
        ));
    }

    let mut resources = Vec::new();
    for doc in serde_yaml::Deserializer::from_str(trimmed) {
        let value = serde_yaml::Value::deserialize(doc).map_err(|err| {
            CoreError::Validation(format!("failed to parse manifest YAML/JSON stream: {err}"))
        })?;
        match value {
            serde_yaml::Value::Null => continue,
            serde_yaml::Value::Sequence(items) => {
                for item in items {
                    if !item.is_null() {
                        resources.push(parse_manifest_resource_value(item)?);
                    }
                }
            }
            other => resources.push(parse_manifest_resource_value(other)?),
        }
    }

    if resources.is_empty() {
        return Err(CoreError::Validation(
            "manifest stream must contain at least one resource document".into(),
        ));
    }

    Ok(resources)
}

/// Validates every resource in a parsed stream as well as cross-document storage profile uniqueness.
pub fn validate_manifest_stream(
    resources: &[ManifestResource],
    allow_private_endpoints: bool,
) -> CoreResult<Vec<String>> {
    validate_manifest_stream_with_options(
        resources,
        allow_private_endpoints,
        allow_private_endpoints,
        &[],
    )
}

/// Validates every resource in a parsed stream with separate storage vs webhook/control SSRF flags
/// and statically configured custom ABR profiles.
pub fn validate_manifest_stream_with_options(
    resources: &[ManifestResource],
    allow_private_storage_endpoints: bool,
    allow_private_webhook_urls: bool,
    custom_profile_names: &[String],
) -> CoreResult<Vec<String>> {
    let mut warnings = Vec::new();
    for resource in resources {
        match resource {
            ManifestResource::StorageProfile(sp) => sp.validate_envelope()?,
            ManifestResource::Deployment(m) => warnings.extend(m.validate_with_options(
                allow_private_storage_endpoints,
                allow_private_webhook_urls,
                custom_profile_names,
            )?),
            other => {
                warnings.extend(other.validate_with_custom_profiles(
                    allow_private_webhook_urls,
                    custom_profile_names,
                )?)
            }
        }
    }

    let all_profiles = resources.iter().flat_map(|res| match res {
        ManifestResource::StorageProfile(sp) => std::slice::from_ref(&sp.spec).iter(),
        ManifestResource::Deployment(m) => m.spec.storage_profiles.iter(),
        _ => [].iter(),
    });
    warnings.extend(validate_storage_profiles_batch(
        all_profiles,
        allow_private_storage_endpoints,
    )?);

    let all_quotas = resources.iter().flat_map(|res| match res {
        ManifestResource::TenantQuota(tq) => std::slice::from_ref(&tq.spec).iter(),
        ManifestResource::Deployment(m) => m.spec.quotas.as_deref().unwrap_or(&[]).iter(),
        _ => [].iter(),
    });
    validate_tenant_quotas_batch(all_quotas)?;

    Ok(warnings)
}

fn sync_v1alpha2_runtime_mirrors(
    auth_idp: &mut AuthIdpAttachmentSpec,
    abr_player: &mut AbrPlayerPolicySpec,
    media_defaults: &mut MediaDefaultsSpec,
    playback_plane: Option<&PlaybackPlaneSpec>,
    distributed_transcode: Option<&DistributedTranscodeSpec>,
) {
    if let Some(pp) = playback_plane {
        if let Some(mode) = pp.auth_mode {
            auth_idp.mode = mode.as_str().to_string();
        }
        if let Some(cookie) = pp.cookie_enabled {
            abr_player.cookie_enabled = cookie;
        }
        if let Some(suppress) = pp.suppress_unsigned_direct_urls {
            abr_player.direct_segment_uris = !suppress;
        }
    }
    if let Some(dt) = distributed_transcode {
        if let Some(enabled) = dt.enabled {
            media_defaults.distributed_chunking = enabled;
        }
        if let Some(secs) = dt.split_min_secs {
            media_defaults.distributed_split_min_secs = secs;
        }
    }
}

impl PlatformManifestV1 {
    /// Parses a manifest document encoded in either YAML or JSON.
    pub fn parse_yaml_or_json(raw: &str) -> CoreResult<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Validation(
                "manifest document must not be empty".into(),
            ));
        }
        let value: serde_yaml::Value = serde_yaml::from_str(trimmed).map_err(|err| {
            CoreError::Validation(format!(
                "failed to parse deployment manifest YAML/JSON: {err}"
            ))
        })?;
        detect_manifest_conflicts_in_value(&value)?;
        let mut parsed = serde_yaml::from_value::<Self>(value).map_err(|err| {
            CoreError::Validation(format!(
                "failed to parse deployment manifest YAML/JSON: {err}"
            ))
        })?;
        sync_v1alpha2_runtime_mirrors(
            &mut parsed.spec.auth_idp,
            &mut parsed.spec.abr_player,
            &mut parsed.spec.media_defaults,
            parsed.spec.playback_plane.as_ref(),
            parsed.spec.distributed_transcode.as_ref(),
        );
        Ok(parsed)
    }

    /// Serializes this manifest cleanly as YAML.
    pub fn to_yaml(&self) -> CoreResult<String> {
        to_yaml_value(self, "deployment manifest")
    }

    /// Returns a copy with all raw secret fields scrubbed and canonical `secret://profile/<id>` refs set.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.spec.compute = copy.spec.compute.redacted();
        copy.spec.metadata_store = copy.spec.metadata_store.redacted();
        copy.spec.job_queue = copy.spec.job_queue.redacted();
        copy.spec.auth_idp = copy.spec.auth_idp.redacted();
        for profile in &mut copy.spec.storage_profiles {
            redact_storage_profile(profile);
        }
        sync_v1alpha2_runtime_mirrors(
            &mut copy.spec.auth_idp,
            &mut copy.spec.abr_player,
            &mut copy.spec.media_defaults,
            copy.spec.playback_plane.as_ref(),
            copy.spec.distributed_transcode.as_ref(),
        );
        copy
    }

    /// Computes a deterministic SHA-256 checksum over the canonical redacted manifest JSON.
    pub fn canonical_sha256(&self) -> CoreResult<String> {
        canonical_sha256_value(&self.redacted())
    }

    /// Validates schema version, compute/storage attachments, secret references, and SSRF URL safety.
    pub fn validate(&self, allow_private_endpoints: bool) -> CoreResult<Vec<String>> {
        self.validate_with_custom_profiles(allow_private_endpoints, &[])
    }

    /// Validates manifest allowing statically configured custom ABR profiles.
    pub fn validate_with_custom_profiles(
        &self,
        allow_private_endpoints: bool,
        custom_profile_names: &[String],
    ) -> CoreResult<Vec<String>> {
        self.validate_with_options(
            allow_private_endpoints,
            allow_private_endpoints,
            custom_profile_names,
        )
    }

    /// Validates manifest with separate storage vs webhook/control SSRF flags and custom profiles.
    pub fn validate_with_options(
        &self,
        allow_private_storage_endpoints: bool,
        allow_private_webhook_urls: bool,
        custom_profile_names: &[String],
    ) -> CoreResult<Vec<String>> {
        validate_api_version(&self.api_version)?;
        validate_expected_kind(&self.kind, MANIFEST_KIND)?;
        validate_non_empty_metadata_name(&self.metadata, MANIFEST_KIND)?;
        validate_compute_attachment(&self.spec.compute, allow_private_webhook_urls)?;
        validate_metadata_store_attachment(&self.spec.metadata_store)?;
        validate_job_queue_attachment(&self.spec.job_queue, allow_private_webhook_urls)?;
        validate_secrets_kms_attachment(&self.spec.secrets_kms)?;
        validate_retention_policy(&self.spec.retention)?;
        validate_observability_spec(&self.spec.observability)?;

        if let Some(ref playback) = self.spec.playback_plane {
            validate_playback_plane(playback)?;
        }
        validate_auth_idp_attachment(
            effective_auth_idp(&self.spec.auth_idp, self.spec.playback_plane.as_ref()).as_ref(),
            allow_private_webhook_urls,
        )?;
        validate_media_defaults_with_custom(&self.spec.media_defaults, custom_profile_names)?;
        validate_retention_policy(&self.spec.retention)?;
        validate_observability_spec(&self.spec.observability)?;
        validate_abr_player_policy(&self.spec.abr_player)?;
        validate_edge_delivery_policy(&self.spec.edge_delivery)?;
        crate::config::validate_csp_values(
            "spec.security.embed_frame_ancestors",
            &self.spec.security.embed_frame_ancestors,
        )?;
        crate::config::validate_csp_values(
            "spec.security.csp_extra_media_origins",
            &self.spec.security.csp_extra_media_origins,
        )?;
        if let Some(ref distributed) = self.spec.distributed_transcode {
            validate_distributed_transcode(distributed)?;
        }
        if let Some(ref quotas) = self.spec.quotas {
            validate_tenant_quotas_batch(quotas.iter())?;
        }

        validate_storage_profiles_batch(
            self.spec.storage_profiles.iter(),
            allow_private_storage_endpoints,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_parse_validate_and_redaction_work_cleanly() {
        let yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-eks-r2
spec:
  compute:
    topology: eks
    worker_executor: kubernetes_job
    worker_image: ghcr.io/example/stream-server:v1
    max_concurrent_jobs: 8
  job_queue:
    provider: http_bridge
    queue_name: stream-transcode
  storage_profiles:
    - id: r2
      provider: r2
      bucket: prod-media
      endpoint: https://acct.r2.cloudflarestorage.com
      is_default_upload: true
      access_key_id: AKIA_SHOULD_REDACT
      secret_access_key: SECRET_SHOULD_REDACT
  auth_idp:
    mode: oidc
    jwks_uri: https://auth.example.com/.well-known/jwks.json
    tenant_claim: org_id
  media_defaults:
    remux_if_compatible: true
    encryption_mode: aes128
"#;
        let parsed = PlatformManifestV1::parse_yaml_or_json(yaml).unwrap();
        let warnings = parsed.validate(false).unwrap();
        assert!(warnings.is_empty());

        let redacted_yaml = parsed.redacted().to_yaml().unwrap();
        assert!(!redacted_yaml.contains("SECRET_SHOULD_REDACT"));
        assert!(!redacted_yaml.contains("AKIA_SHOULD_REDACT"));
        assert!(redacted_yaml.contains("secret://profile/r2"));

        // Rejects conflicting global defaults & SSRF endpoints cleanly.
        let mut conflicting = parsed.clone();
        conflicting
            .spec
            .storage_profiles
            .push(StorageProfileManifestSpec {
                id: "s3-2".into(),
                provider: "s3".into(),
                is_default_upload: true,
                enabled: true,
                ..Default::default()
            });
        assert!(conflicting.validate(false).is_err());

        let mut ssrf_manifest = parsed;
        ssrf_manifest.spec.compute.worker_executor = "external_webhook".into();
        ssrf_manifest.spec.compute.webhook_url =
            Some("http://169.254.169.254/latest/meta-data".into());
        assert!(ssrf_manifest.validate(false).is_err());
    }

    #[test]
    fn parse_manifest_stream_parses_single_and_multi_doc_streams_skipping_empty_docs() {
        let storage_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-prod
spec:
  id: r2_prod
  provider: r2
  bucket: media-prod
  endpoint: https://acct.r2.cloudflarestorage.com
  is_default_upload: true
  enabled: true
"#;
        let single = parse_manifest_stream(storage_yaml).unwrap();
        assert_eq!(single.len(), 1);
        assert!(matches!(single[0], ManifestResource::StorageProfile(_)));
        assert!(single[0].validate(false).is_ok());

        let multi_yaml = "\u{feff}---\n# leading empty document\n---\napi_version: streamstudio.io/v1alpha1\nkind: DeploymentManifest\nmetadata:\n  name: core-box\nspec:\n  compute:\n    topology: embedded\n    worker_executor: embedded\n    max_concurrent_jobs: 2\n---\n\n---\napi_version: streamstudio.io/v1alpha1\nkind: StorageProfile\nmetadata:\n  name: s3-archive\nspec:\n  id: s3_archive\n  provider: s3\n  bucket: archive-bucket\n  endpoint: https://s3.us-east-1.amazonaws.com\n  enabled: true\n  access_key_id: AKIA_TEST\n  secret_access_key: SECRET_TEST\n---\napi_version: streamstudio.io/v1alpha1\nkind: RuntimePolicy\nmetadata:\n  name: default-runtime\nspec:\n  auth_idp:\n    mode: oidc\n    jwks_uri: https://auth.example.com/.well-known/jwks.json\n  media_defaults:\n    profiles: [\"720p\", \"1080p\"]\n    remux_if_compatible: true\n    encryption_mode: aes128\n---\napi_version: streamstudio.io/v1alpha1\nkind: DispatchPolicy\nmetadata:\n  name: k8s-workers\nspec:\n  topology: eks\n  worker_executor: kubernetes_job\n  worker_image: ghcr.io/example/stream-worker:v1\n  max_concurrent_jobs: 4\n---\n";

        let resources = parse_manifest_stream(multi_yaml).unwrap();
        assert_eq!(resources.len(), 4);
        assert!(matches!(resources[0], ManifestResource::Deployment(_)));
        assert!(matches!(resources[1], ManifestResource::StorageProfile(_)));
        assert!(matches!(resources[2], ManifestResource::RuntimePolicy(_)));
        assert!(matches!(resources[3], ManifestResource::DispatchPolicy(_)));

        let warnings = validate_manifest_stream(&resources, false).unwrap();
        assert!(warnings.is_empty());

        if let ManifestResource::RuntimePolicy(rp) = &resources[2] {
            assert_eq!(rp.spec.auth_idp.mode, "oidc");
            assert!(rp.spec.media_defaults.remux_if_compatible);
            assert_eq!(rp.spec.media_defaults.encryption_mode, "aes128");
        } else {
            panic!("expected RuntimePolicy variant");
        }
    }

    #[test]
    fn parse_manifest_stream_rejects_unknown_kind_unsupported_api_version_and_empty_stream() {
        let unknown_kind = r#"
api_version: streamstudio.io/v1alpha1
kind: UnknownResource
metadata:
  name: nope
"#;
        assert!(parse_manifest_stream(unknown_kind).is_err());

        let bad_version = r#"
api_version: streamstudio.io/v99alpha1
kind: StorageProfile
metadata:
  name: r2
spec:
  id: r2
"#;
        assert!(parse_manifest_stream(bad_version).is_err());

        let missing_kind = r#"
api_version: streamstudio.io/v1alpha1
metadata:
  name: missing-kind
"#;
        assert!(parse_manifest_stream(missing_kind).is_err());

        assert!(parse_manifest_stream("").is_err());
        assert!(parse_manifest_stream("---\n# only comments\n---\n").is_err());
    }

    #[test]
    fn manifest_resources_reject_missing_name_or_id() {
        let missing_profile_name = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: ""
spec:
  id: r2_prod
  provider: r2
"#;
        let parsed = parse_manifest_stream(missing_profile_name).unwrap();
        assert!(parsed[0].validate(false).is_err());

        let missing_profile_id = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-prod
spec:
  id: ""
  provider: r2
"#;
        let parsed = parse_manifest_stream(missing_profile_id).unwrap();
        assert!(parsed[0].validate(false).is_err());

        let missing_runtime_name = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
spec:
  auth_idp:
    mode: api_key
"#;
        let parsed = parse_manifest_stream(missing_runtime_name).unwrap();
        assert!(parsed[0].validate(false).is_err());

        let missing_dispatch_name = r#"
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
spec:
  worker_executor: embedded
  max_concurrent_jobs: 1
"#;
        let parsed = parse_manifest_stream(missing_dispatch_name).unwrap();
        assert!(parsed[0].validate(false).is_err());
    }

    #[test]
    fn manifest_resources_reject_ssrf_and_private_endpoints() {
        let ssrf_storage = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: local-minio
spec:
  id: minio
  provider: s3
  endpoint: http://169.254.169.254/latest/meta-data
"#;
        let storage_res = parse_manifest_stream(ssrf_storage).unwrap();
        assert!(storage_res[0].validate(false).is_err());
        // Cloud metadata endpoints must remain blocked even when allow_private_endpoints = true.
        assert!(storage_res[0].validate(true).is_err());

        let internal_minio = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: internal-minio
spec:
  id: minio
  provider: s3
  endpoint: http://stream-minio:9000
"#;
        let minio_res = parse_manifest_stream(internal_minio).unwrap();
        assert!(minio_res[0].validate(false).is_err());
        assert!(minio_res[0].validate(true).is_ok());

        let ssrf_dispatch = r#"
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: webhook-dispatch
spec:
  topology: remote_worker
  worker_executor: external_webhook
  webhook_url: http://127.0.0.1:9000/dispatch
  max_concurrent_jobs: 2
"#;
        let dispatch_res = parse_manifest_stream(ssrf_dispatch).unwrap();
        assert!(dispatch_res[0].validate(false).is_err());
        assert!(dispatch_res[0].validate(true).is_ok());

        let ssrf_runtime = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: oidc-private
spec:
  auth_idp:
    mode: oidc
    jwks_uri: http://10.0.0.8:8080/jwks.json
"#;
        let runtime_res = parse_manifest_stream(ssrf_runtime).unwrap();
        assert!(runtime_res[0].validate(false).is_err());
        assert!(runtime_res[0].validate(true).is_err());

        let https_private_runtime = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: oidc-private-https
spec:
  auth_idp:
    mode: oidc
    jwks_uri: https://10.0.0.8:8080/jwks.json
"#;
        let https_runtime_res = parse_manifest_stream(https_private_runtime).unwrap();
        assert!(https_runtime_res[0].validate(false).is_err());
        assert!(https_runtime_res[0].validate(true).is_ok());
    }

    #[test]
    fn storage_profile_redacted_strips_secrets_and_preserves_or_sets_secret_ref() {
        let yaml_without_ref = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-prod
spec:
  id: r2_prod
  provider: r2
  bucket: media-prod
  endpoint: https://acct.r2.cloudflarestorage.com
  access_key_id: AKIA_SECRET_KEY_ID
  secret_access_key: SUPER_SECRET_ACCESS_KEY
"#;
        let parsed = parse_manifest_stream(yaml_without_ref).unwrap();
        let redacted = parsed[0].redacted();
        match &redacted {
            ManifestResource::StorageProfile(sp) => {
                assert_eq!(sp.spec.access_key_id, None);
                assert_eq!(sp.spec.secret_access_key, None);
                assert_eq!(
                    sp.spec.secret_ref.as_deref(),
                    Some("secret://profile/r2_prod")
                );
            }
            _ => panic!("expected StorageProfile"),
        }
        let redacted_yaml = redacted.to_yaml().unwrap();
        assert!(!redacted_yaml.contains("AKIA_SECRET_KEY_ID"));
        assert!(!redacted_yaml.contains("SUPER_SECRET_ACCESS_KEY"));
        assert!(redacted_yaml.contains("secret://profile/r2_prod"));

        let yaml_with_custom_ref = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-custom
spec:
  id: r2_custom
  provider: r2
  secret_ref: secret://profile/shared-r2-creds
  access_key_id: AKIA_TEMP
  secret_access_key: SECRET_TEMP
"#;
        let custom_parsed = parse_manifest_stream(yaml_with_custom_ref).unwrap();
        let custom_redacted = custom_parsed[0].redacted();
        match &custom_redacted {
            ManifestResource::StorageProfile(sp) => {
                assert_eq!(sp.spec.access_key_id, None);
                assert_eq!(sp.spec.secret_access_key, None);
                assert_eq!(
                    sp.spec.secret_ref.as_deref(),
                    Some("secret://profile/shared-r2-creds")
                );
            }
            _ => panic!("expected StorageProfile"),
        }
    }

    #[test]
    fn manifest_stream_supports_json_arrays_serde_and_cross_doc_profile_checks() {
        let json_array = r#"[
          {
            "api_version": "streamstudio.io/v1alpha1",
            "kind": "StorageProfile",
            "metadata": { "name": "r2-a" },
            "spec": {
              "id": "r2_a",
              "provider": "r2",
              "endpoint": "https://acct.r2.cloudflarestorage.com",
              "is_default_upload": true,
              "enabled": true,
              "secret_access_key": "RAW_A"
            }
          },
          {
            "api_version": "streamstudio.io/v1alpha1",
            "kind": "RuntimePolicy",
            "metadata": { "name": "rt-a" },
            "spec": {
              "media_defaults": { "encryption_mode": "none" }
            }
          }
        ]"#;
        let parsed_stream = parse_manifest_stream(json_array).unwrap();
        assert_eq!(parsed_stream.len(), 2);
        assert!(validate_manifest_stream(&parsed_stream, false).is_ok());

        let parsed_serde: Vec<ManifestResource> = serde_json::from_str(json_array).unwrap();
        assert_eq!(parsed_serde, parsed_stream);

        let serialized_json = serde_json::to_string(&parsed_stream[0].redacted()).unwrap();
        assert!(!serialized_json.contains("RAW_A"));
        assert!(serialized_json.contains("secret://profile/r2_a"));

        // Duplicate default upload across two standalone StorageProfile docs must fail stream validation.
        let conflicting_stream = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-1
spec:
  id: r2_1
  provider: r2
  is_default_upload: true
  enabled: true
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: s3-2
spec:
  id: s3_2
  provider: s3
  is_default_upload: true
  enabled: true
"#;
        let parsed_conflict = parse_manifest_stream(conflicting_stream).unwrap();
        assert!(validate_manifest_stream(&parsed_conflict, false).is_err());
    }

    #[test]
    fn validate_manifest_stream_avoids_duplicate_and_false_positive_secret_ref_warnings() {
        // Profile A references profile B (both present in the same stream, with mixed case/whitespace):
        // must produce zero false-positive external secret_ref warnings.
        let shared_stream = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: profile-a
spec:
  id: profile_a
  provider: r2
  secret_ref: secret://profile/Profile_B
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: profile-b
spec:
  id: " Profile_B "
  provider: r2
"#;
        let parsed_shared = parse_manifest_stream(shared_stream).unwrap();
        let shared_warnings = validate_manifest_stream(&parsed_shared, false).unwrap();
        assert!(
            shared_warnings.is_empty(),
            "expected zero warnings when referenced profile is in stream, got: {shared_warnings:?}"
        );

        // Profile referencing a truly external secret_ref must emit exactly ONE warning (not duplicated).
        let external_stream = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: profile-ext
spec:
  id: profile_ext
  provider: s3
  secret_ref: secret://profile/existing-db-profile
"#;
        let parsed_ext = parse_manifest_stream(external_stream).unwrap();
        let ext_warnings = validate_manifest_stream(&parsed_ext, false).unwrap();
        assert_eq!(
            ext_warnings.len(),
            1,
            "expected exactly 1 warning for external secret_ref, got: {ext_warnings:?}"
        );
    }

    #[test]
    fn runtime_policy_manifest_roundtrips_retention_abr_and_security_knobs() {
        let yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: prod-policy
spec:
  media_defaults:
    profiles: ["360p", "720p", "1080p"]
    encode_preset: faster
    ffmpeg_threads: 4
    segment_duration_secs: 4
    gop_size: 96
  retention:
    upload_retention_secs: 172800
    enable_upload_resumption: true
    recommended_chunk_bytes: 8388608
    deletion_batch_size: 1000
    deletion_max_retries: 12
  abr_player:
    strategy: youtube_balanced
    default_bandwidth_bps: 8000000
    min_payload_sample_bytes: 65536
    min_buffer_secs: 8
    max_buffer_secs: 30
    direct_segment_uris: true
  security:
    embed_frame_ancestors: ["https://player.example.com"]
    enable_hsts: true
    csp_extra_media_origins: ["https://cdn.example.com"]
"#;
        let parsed = parse_manifest_stream(yaml).unwrap();
        assert_eq!(parsed.len(), 1);
        match &parsed[0] {
            ManifestResource::RuntimePolicy(rp) => {
                assert_eq!(rp.spec.media_defaults.segment_duration_secs, 4);
                assert_eq!(rp.spec.media_defaults.gop_size, 96);
                assert_eq!(rp.spec.retention.upload_retention_secs, 172_800);
                assert!(rp.spec.retention.enable_upload_resumption);
                assert_eq!(rp.spec.abr_player.strategy, "youtube_balanced");
                assert!(rp.spec.abr_player.direct_segment_uris);
                assert_eq!(
                    rp.spec.security.embed_frame_ancestors,
                    vec!["https://player.example.com"]
                );
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn preflight_validator_rejects_unsafe_ecs_and_remote_k8s_configs() {
        let mut ecs_bad = ComputeAttachmentSpec {
            topology: "ecs".into(),
            worker_executor: "ecs_task".into(),
            ecs_cluster: Some("prod".into()),
            ecs_task_definition: Some("worker:1".into()),
            ecs_launch_type: Some("FARGATE".into()),
            ecs_subnets: vec![],
            ..ComputeAttachmentSpec::default()
        };
        assert!(validate_compute_attachment(&ecs_bad, false).is_err());
        ecs_bad.ecs_subnets = vec!["subnet-123".into()];
        assert!(validate_compute_attachment(&ecs_bad, false).is_ok());

        let k8s_remote_bad = ComputeAttachmentSpec {
            topology: "eks".into(),
            worker_executor: "kubernetes_job".into(),
            worker_image: Some("ghcr.io/example/worker:v1".into()),
            k8s_api_endpoint: Some("https://eks-remote.example.com:6443".into()),
            k8s_ca_cert_pem: None,
            k8s_bearer_token_secret_ref: None,
            ..ComputeAttachmentSpec::default()
        };
        assert!(validate_compute_attachment(&k8s_remote_bad, false).is_err());
    }

    #[test]
    fn media_defaults_reject_cenc_clear_key_and_invalid_segment_duration() {
        let bad_cenc = MediaDefaultsSpec {
            encryption_mode: "cenc_clear_key".into(),
            ..MediaDefaultsSpec::default()
        };
        assert!(validate_media_defaults(&bad_cenc).is_err());

        let bad_seg = MediaDefaultsSpec {
            segment_duration_secs: 0,
            ..MediaDefaultsSpec::default()
        };
        assert!(validate_media_defaults(&bad_seg).is_err());

        let mut cfg = crate::AppConfig::default();
        cfg.transcoder.encryption_mode = "cenc_clear_key".into();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn platform_manifest_queue_provider_matches_config_backend_and_host_checks() {
        let mut manifest = PlatformManifestV1::default();
        assert!(manifest.validate(false).is_err());
        manifest.metadata.name = "test-cluster".into();
        manifest.spec.job_queue.provider = "sqs".into();
        assert!(manifest.validate(false).is_err());

        for valid_provider in ["sql_poll", "redis_streams", "http_bridge"] {
            manifest.spec.job_queue.provider = valid_provider.into();
            manifest.validate(false).expect("supported provider passes");
        }

        let http_evil_localhost = ComputeAttachmentSpec {
            topology: "eks".into(),
            worker_executor: "kubernetes_job".into(),
            worker_image: Some("ghcr.io/example/worker:v1".into()),
            k8s_api_endpoint: Some("http://evil.com/localhost".into()),
            ..ComputeAttachmentSpec::default()
        };
        assert!(validate_compute_attachment(&http_evil_localhost, false).is_err());

        let https_evil_k8s_path = ComputeAttachmentSpec {
            topology: "eks".into(),
            worker_executor: "kubernetes_job".into(),
            worker_image: Some("ghcr.io/example/worker:v1".into()),
            k8s_api_endpoint: Some("https://evil.com/kubernetes.default.svc".into()),
            ..ComputeAttachmentSpec::default()
        };
        assert!(validate_compute_attachment(&https_evil_k8s_path, false).is_err());

        let bad_prof = StorageProfileManifestSpec {
            id: "bad profile!".into(),
            provider: "local".into(),
            ..StorageProfileManifestSpec::default()
        };
        assert!(validate_storage_profile(&bad_prof, false, &[]).is_err());

        manifest.spec.media_defaults.profiles = vec!["custom-4k".into()];
        assert!(manifest.validate(false).is_err());
        manifest
            .validate_with_custom_profiles(false, &["custom-4k".to_string()])
            .expect("custom profile passed to validate_media_defaults should succeed");
    }

    #[test]
    fn tagged_multi_infra_manifest_specs_roundtrip_and_reject_cross_provider_fields() {
        let tagged_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: tagged-ecs
spec:
  compute:
    type: ecs_task
    ecs_cluster: prod-cluster
    ecs_task_definition: worker-task:3
    ecs_launch_type: FARGATE
    ecs_subnets: ["subnet-123"]
  metadata_store:
    type: postgres
    max_connections: 32
  job_queue:
    type: redis_streams
    endpoint: rediss://redis.internal:6379
    queue_name: vss_jobs
  secrets_kms:
    type: aws_kms
    key_ref: alias/vss-prod
"#;
        let doc: PlatformManifestV1 =
            serde_yaml::from_str(tagged_yaml).expect("tagged yaml parses");
        assert_eq!(doc.spec.compute.worker_executor, "ecs_task");
        assert_eq!(
            doc.spec.compute.ecs_cluster.as_deref(),
            Some("prod-cluster")
        );
        assert_eq!(doc.spec.metadata_store.provider, "postgres");
        assert_eq!(doc.spec.job_queue.provider, "redis_streams");
        assert_eq!(doc.spec.secrets_kms.provider, "aws_kms");
        doc.validate(false).expect("valid tagged manifest passes");

        let cross_provider_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: invalid-cross-provider
spec:
  compute:
    type: ecs_task
    ecs_cluster: prod-cluster
    ecs_task_definition: worker-task:3
    k8s_namespace: bad-cross-provider
"#;
        let parse_err = serde_yaml::from_str::<PlatformManifestV1>(cross_provider_yaml)
            .expect_err("k8s_namespace inside type: ecs_task must fail at parse time");
        assert!(parse_err.to_string().contains("k8s_namespace"));
    }
}
