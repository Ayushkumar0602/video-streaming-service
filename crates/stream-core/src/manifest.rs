//! Versioned declarative "Core Box + Attachment Manifest" schema (`PlatformManifestV1`).

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{validate_webhook_target_url, CoreError, CoreResult};

pub const MANIFEST_API_VERSION: &str = "streamstudio.io/v1alpha1";
pub const MANIFEST_KIND: &str = "DeploymentManifest";

/// Versioned declarative platform topology & attachment contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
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
#[serde(default)]
pub struct ManifestMetadata {
    pub name: String,
    pub environment: Option<String>,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PlatformManifestSpec {
    pub compute: ComputeAttachmentSpec,
    pub metadata_store: MetadataStoreAttachmentSpec,
    pub job_queue: JobQueueAttachmentSpec,
    pub secrets_kms: SecretsKmsAttachmentSpec,
    pub storage_profiles: Vec<StorageProfileManifestSpec>,
    pub auth_idp: AuthIdpAttachmentSpec,
    pub media_defaults: MediaDefaultsSpec,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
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
    pub worker_image: Option<String>,
    pub ecs_cluster: Option<String>,
    pub ecs_task_definition: Option<String>,
    pub webhook_url: Option<String>,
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
            worker_image: None,
            ecs_cluster: None,
            ecs_task_definition: None,
            webhook_url: None,
            autoscaling_hints: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MetadataStoreAttachmentSpec {
    pub provider: String,
    pub max_connections: u32,
    pub read_replica_url_secret: Option<String>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobQueueAttachmentSpec {
    pub provider: String,
    pub endpoint: Option<String>,
    pub queue_name: Option<String>,
    pub visibility_secs: u64,
    pub dlq_name: Option<String>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SecretsKmsAttachmentSpec {
    pub provider: String,
    pub key_ref: Option<String>,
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
#[serde(default)]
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
#[serde(default)]
pub struct AuthIdpAttachmentSpec {
    pub mode: String,
    pub issuer: Option<String>,
    pub jwks_uri: Option<String>,
    pub audience: Option<String>,
    pub tenant_claim: Option<String>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MediaDefaultsSpec {
    pub profiles: Vec<String>,
    pub remux_if_compatible: bool,
    pub encryption_mode: String,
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
        serde_yaml::from_str::<Self>(trimmed).map_err(|err| {
            CoreError::Validation(format!(
                "failed to parse deployment manifest YAML/JSON: {err}"
            ))
        })
    }

    /// Serializes this manifest cleanly as YAML.
    pub fn to_yaml(&self) -> CoreResult<String> {
        serde_yaml::to_string(self).map_err(|err| {
            CoreError::External(format!(
                "failed to serialize deployment manifest YAML: {err}"
            ))
        })
    }

    /// Returns a copy with all raw secret fields scrubbed and canonical `secret://profile/<id>` refs set.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        for profile in &mut copy.spec.storage_profiles {
            if profile.secret_ref.is_none() && !profile.id.trim().is_empty() {
                profile.secret_ref = Some(format!("secret://profile/{}", profile.id.trim()));
            }
            profile.access_key_id = None;
            profile.secret_access_key = None;
        }
        copy
    }

    /// Computes a deterministic SHA-256 checksum over the canonical redacted manifest JSON.
    pub fn canonical_sha256(&self) -> CoreResult<String> {
        let canonical = serde_json::to_vec(&self.redacted()).map_err(|err| {
            CoreError::External(format!("failed computing manifest canonical JSON: {err}"))
        })?;
        Ok(hex::encode(Sha256::digest(&canonical)))
    }

    /// Validates schema version, compute/storage attachments, secret references, and SSRF URL safety.
    pub fn validate(&self, allow_private_endpoints: bool) -> CoreResult<Vec<String>> {
        let mut warnings = Vec::new();
        if self.api_version.trim() != MANIFEST_API_VERSION {
            return Err(CoreError::Validation(format!(
                "unsupported manifest api_version '{}' (expected '{MANIFEST_API_VERSION}')",
                self.api_version
            )));
        }
        if self.kind.trim() != MANIFEST_KIND {
            return Err(CoreError::Validation(format!(
                "unsupported manifest kind '{}' (expected '{MANIFEST_KIND}')",
                self.kind
            )));
        }

        if self.spec.compute.max_concurrent_jobs == 0 {
            return Err(CoreError::Validation(
                "spec.compute.max_concurrent_jobs must be greater than 0".into(),
            ));
        }

        match self
            .spec
            .compute
            .worker_executor
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "embedded" => {}
            "kubernetes_job" => {
                if self
                    .spec
                    .compute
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
                if let Some(ref ep) = self.spec.compute.k8s_api_endpoint {
                    validate_webhook_target_url(
                        "spec.compute.k8s_api_endpoint",
                        ep,
                        allow_private_endpoints,
                    )?;
                }
            }
            "ecs_task" => {
                if self
                    .spec
                    .compute
                    .ecs_cluster
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
                    || self
                        .spec
                        .compute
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
            }
            "external_webhook" => {
                let url = self
                    .spec
                    .compute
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
                validate_webhook_target_url(
                    "spec.compute.webhook_url",
                    url,
                    allow_private_endpoints,
                )?;
            }
            other => {
                return Err(CoreError::Validation(format!(
                    "unsupported spec.compute.worker_executor '{other}'"
                )));
            }
        }

        match self
            .spec
            .job_queue
            .provider
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "sql_poll" | "sqs" | "redis_streams" | "nats" => {}
            other => {
                return Err(CoreError::Validation(format!(
                    "unsupported spec.job_queue.provider '{other}'"
                )));
            }
        }

        match self.spec.auth_idp.mode.trim().to_ascii_lowercase().as_str() {
            "disabled" | "api_key" | "jwt" => {}
            "oidc" => {
                let jwks = self
                    .spec
                    .auth_idp
                    .jwks_uri
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CoreError::Validation(
                            "spec.auth_idp.jwks_uri is required when auth_idp.mode = 'oidc'".into(),
                        )
                    })?;
                validate_webhook_target_url(
                    "spec.auth_idp.jwks_uri",
                    jwks,
                    allow_private_endpoints,
                )?;
            }
            other => {
                return Err(CoreError::Validation(format!(
                    "unsupported spec.auth_idp.mode '{other}'"
                )));
            }
        }

        match self
            .spec
            .media_defaults
            .encryption_mode
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "none" | "aes128" | "cenc_clear_key" => {}
            other => {
                return Err(CoreError::Validation(format!(
                    "unsupported spec.media_defaults.encryption_mode '{other}'"
                )));
            }
        }

        let mut seen_ids = HashSet::new();
        let mut default_scopes: HashSet<Option<String>> = HashSet::new();
        for profile in &self.spec.storage_profiles {
            let id = profile.id.trim().to_ascii_lowercase();
            if id.is_empty() {
                return Err(CoreError::Validation(
                    "storage profile id must not be empty".into(),
                ));
            }
            if !seen_ids.insert(id.clone()) {
                return Err(CoreError::Validation(format!(
                    "duplicate storage profile id '{id}' in manifest"
                )));
            }
            let provider = profile.provider.trim().to_ascii_lowercase();
            if !matches!(provider.as_str(), "local" | "s3" | "r2" | "azblob" | "gcs") {
                return Err(CoreError::Validation(format!(
                    "unsupported storage profile provider '{provider}' on '{id}'"
                )));
            }
            if let Some(ref sref) = profile.secret_ref {
                let trimmed_ref = sref.trim();
                if !trimmed_ref.starts_with("secret://") || trimmed_ref == "secret://" {
                    return Err(CoreError::Validation(format!(
                        "invalid secret_ref '{trimmed_ref}' on storage profile '{id}' (must start with 'secret://')"
                    )));
                }
                if trimmed_ref.contains(&format!("secret://profile/{id}/self"))
                    || trimmed_ref
                        .strip_prefix("secret://profile/")
                        .is_some_and(|target| {
                            target != id
                                && !self.spec.storage_profiles.iter().any(|p| p.id == target)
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
    provider: sqs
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
}
