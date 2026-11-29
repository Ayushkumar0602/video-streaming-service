//! Runtime storage location router supporting EC2 local storage alongside dynamic Cloudflare R2.

use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use stream_core::{
    mask_secret, new_id, validate_webhook_target_url, CoreError, CoreResult, R2StatusSummary,
    RuntimeR2Config, StorageBackend, StorageBackendKind, StorageResolver, StorageRuntimeStatus,
};
use tracing::{info, warn};

use crate::OpenDalStorage;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedR2State {
    config: RuntimeR2Config,
    active_upload_target: String,
    last_verified_at: Option<DateTime<Utc>>,
}

struct RuntimeState {
    active_target: String,
    r2_storage: Option<Arc<dyn StorageBackend>>,
    r2_config: Option<RuntimeR2Config>,
    last_verified_at: Option<DateTime<Utc>>,
}

/// Hybrid [`StorageResolver`] preserving primary local/S3 storage while allowing dynamic
/// Cloudflare R2 attachment, live connection probing, and per-video storage routing.
pub struct RuntimeStorageResolver {
    default_backend: StorageBackendKind,
    primary: Arc<dyn StorageBackend>,
    persistence_path: Option<PathBuf>,
    allow_private_endpoints: bool,
    inner: RwLock<RuntimeState>,
}

impl RuntimeStorageResolver {
    /// Initializes a [`RuntimeStorageResolver`] and loads any previously persisted R2 settings.
    pub async fn new(
        default_backend: StorageBackendKind,
        primary: Arc<dyn StorageBackend>,
        persistence_path: Option<PathBuf>,
    ) -> Self {
        Self::with_options(default_backend, primary, persistence_path, false).await
    }

    /// Initializes a [`RuntimeStorageResolver`] with explicit private-endpoint allowance (tests).
    pub async fn with_options(
        default_backend: StorageBackendKind,
        primary: Arc<dyn StorageBackend>,
        persistence_path: Option<PathBuf>,
        allow_private_endpoints: bool,
    ) -> Self {
        let default_loc = default_backend.as_str().to_string();
        let mut initial = RuntimeState {
            active_target: default_loc.clone(),
            r2_storage: None,
            r2_config: None,
            last_verified_at: None,
        };

        if let Some(ref path) = persistence_path {
            if let Ok(raw) = tokio::fs::read_to_string(path).await {
                match serde_json::from_str::<PersistedR2State>(&raw) {
                    Ok(saved) => match build_r2_storage(&saved.config, allow_private_endpoints) {
                        Ok((normalized, op)) => {
                            let target = if saved.active_upload_target == "r2" {
                                "r2".to_string()
                            } else {
                                default_loc.clone()
                            };
                            info!(
                                bucket = %normalized.bucket,
                                endpoint = %normalized.endpoint,
                                active_upload_target = %target,
                                "loaded persisted Cloudflare R2 runtime configuration"
                            );
                            initial.active_target = target;
                            initial.r2_storage = Some(Arc::new(op));
                            initial.r2_config = Some(normalized);
                            initial.last_verified_at = saved.last_verified_at;
                        }
                        Err(err) => {
                            warn!(error = %err, "ignoring invalid persisted R2 runtime config");
                        }
                    },
                    Err(err) => {
                        warn!(error = %err, "failed to parse persisted R2 runtime config JSON");
                    }
                }
            }
        }

        Self {
            default_backend,
            primary,
            persistence_path,
            allow_private_endpoints,
            inner: RwLock::new(initial),
        }
    }

    async fn persist_state(&self, snapshot: Option<PersistedR2State>) -> CoreResult<()> {
        let Some(ref path) = self.persistence_path else {
            return Ok(());
        };

        match snapshot {
            Some(state) => {
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() {
                        tokio::fs::create_dir_all(parent).await.map_err(|err| {
                            CoreError::Storage(format!(
                                "failed to create R2 config directory '{}': {err}",
                                parent.display()
                            ))
                        })?;
                    }
                }
                let json = serde_json::to_vec_pretty(&state).map_err(|err| {
                    CoreError::External(format!("failed to serialize R2 config: {err}"))
                })?;
                let tmp = path.with_extension("json.tmp");
                tokio::fs::write(&tmp, &json).await.map_err(|err| {
                    CoreError::Storage(format!(
                        "failed to write R2 config '{}': {err}",
                        tmp.display()
                    ))
                })?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let perms = std::fs::Permissions::from_mode(0o600);
                    let _ = tokio::fs::set_permissions(&tmp, perms).await;
                }
                tokio::fs::rename(&tmp, path).await.map_err(|err| {
                    CoreError::Storage(format!(
                        "failed to finalize R2 config '{}': {err}",
                        path.display()
                    ))
                })?;
            }
            None => {
                if tokio::fs::try_exists(path).await.unwrap_or(false) {
                    let _ = tokio::fs::remove_file(path).await;
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl StorageResolver for RuntimeStorageResolver {
    fn default_upload_location(&self) -> String {
        let guard = self.inner.read().unwrap_or_else(|p| p.into_inner());
        guard.active_target.clone()
    }

    fn resolve(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
        let normalized = location.trim().to_ascii_lowercase();
        let default_loc = self.default_backend.as_str();
        if normalized.is_empty() || normalized == default_loc {
            return Ok(Arc::clone(&self.primary));
        }
        if normalized == "r2" {
            let guard = self.inner.read().unwrap_or_else(|p| p.into_inner());
            if let Some(ref storage) = guard.r2_storage {
                return Ok(Arc::clone(storage));
            }
            return Err(CoreError::Validation(
                "Cloudflare R2 is not configured; connect R2 in Settings/Storage to store or stream R2 videos"
                    .to_string(),
            ));
        }
        Err(CoreError::Validation(format!(
            "unsupported storage location '{location}' on server with default '{default_loc}'"
        )))
    }

    fn status(&self) -> StorageRuntimeStatus {
        let guard = self.inner.read().unwrap_or_else(|p| p.into_inner());
        build_status(self.default_backend, &guard)
    }

    fn delete_raw_after_ready(&self, location: &str) -> Option<bool> {
        if location.trim().eq_ignore_ascii_case("r2") {
            let guard = self.inner.read().unwrap_or_else(|p| p.into_inner());
            return guard
                .r2_config
                .as_ref()
                .map(|cfg| cfg.delete_raw_after_ready);
        }
        None
    }

    async fn set_active_upload_target(&self, target: &str) -> CoreResult<StorageRuntimeStatus> {
        let normalized = target.trim().to_ascii_lowercase();
        let default_loc = self.default_backend.as_str();
        let (status, persisted) = {
            let mut guard = self.inner.write().unwrap_or_else(|p| p.into_inner());
            if normalized == default_loc {
                guard.active_target = default_loc.to_string();
            } else if normalized == "r2" {
                if guard.r2_storage.is_none() {
                    return Err(CoreError::Validation(
                        "connect and verify Cloudflare R2 before selecting it as the active upload target"
                            .to_string(),
                    ));
                }
                guard.active_target = "r2".to_string();
            } else {
                return Err(CoreError::Validation(format!(
                    "unknown upload target '{target}' (expected '{default_loc}' or 'r2')"
                )));
            }
            let persisted = guard.r2_config.clone().map(|config| PersistedR2State {
                config,
                active_upload_target: guard.active_target.clone(),
                last_verified_at: guard.last_verified_at,
            });
            (build_status(self.default_backend, &guard), persisted)
        };
        if persisted.is_some() {
            self.persist_state(persisted).await?;
        }
        Ok(status)
    }

    async fn test_r2_connection(&self, cfg: &RuntimeR2Config) -> CoreResult<u64> {
        let (_, storage) = build_r2_storage(cfg, self.allow_private_endpoints)?;
        probe_r2_roundtrip(&storage).await
    }

    async fn configure_r2(
        &self,
        cfg: RuntimeR2Config,
        make_active: bool,
    ) -> CoreResult<StorageRuntimeStatus> {
        let (normalized, storage) = build_r2_storage(&cfg, self.allow_private_endpoints)?;
        probe_r2_roundtrip(&storage).await?;

        let now = Utc::now();
        let storage_arc: Arc<dyn StorageBackend> = Arc::new(storage);
        let default_loc = self.default_backend.as_str().to_string();
        let (status, persisted) = {
            let mut guard = self.inner.write().unwrap_or_else(|p| p.into_inner());
            guard.r2_storage = Some(storage_arc);
            guard.r2_config = Some(normalized.clone());
            guard.last_verified_at = Some(now);
            if make_active {
                guard.active_target = "r2".to_string();
            } else if guard.active_target.is_empty() {
                guard.active_target = default_loc;
            }
            let persisted = PersistedR2State {
                config: normalized,
                active_upload_target: guard.active_target.clone(),
                last_verified_at: guard.last_verified_at,
            };
            (build_status(self.default_backend, &guard), Some(persisted))
        };

        self.persist_state(persisted).await?;
        info!(
            bucket = ?status.r2.bucket,
            active_upload_target = %status.active_upload_target,
            "Cloudflare R2 storage configured and verified"
        );
        Ok(status)
    }

    async fn clear_r2(&self) -> CoreResult<StorageRuntimeStatus> {
        let default_loc = self.default_backend.as_str().to_string();
        let status = {
            let mut guard = self.inner.write().unwrap_or_else(|p| p.into_inner());
            guard.active_target = default_loc;
            guard.r2_storage = None;
            guard.r2_config = None;
            guard.last_verified_at = None;
            build_status(self.default_backend, &guard)
        };
        self.persist_state(None).await?;
        Ok(status)
    }
}

fn build_status(default_backend: StorageBackendKind, state: &RuntimeState) -> StorageRuntimeStatus {
    let default_str = default_backend.as_str().to_string();
    let mut available = vec![default_str.clone()];
    let mut presigned_targets = Vec::new();
    if default_backend == StorageBackendKind::S3 {
        presigned_targets.push(default_str.clone());
    }
    if state.r2_storage.is_some() {
        available.push("r2".to_string());
        presigned_targets.push("r2".to_string());
    }
    let r2 = match &state.r2_config {
        Some(cfg) => R2StatusSummary {
            configured: true,
            bucket: Some(cfg.bucket.clone()),
            endpoint: Some(cfg.endpoint.clone()),
            region: Some(cfg.region.clone()),
            public_base_url: cfg.public_base_url.clone(),
            access_key_id_masked: Some(mask_secret(&cfg.access_key_id)),
            delete_raw_after_ready: cfg.delete_raw_after_ready,
            last_verified_at: state.last_verified_at,
        },
        None => R2StatusSummary::default(),
    };

    StorageRuntimeStatus {
        default_backend: default_str,
        active_upload_target: state.active_target.clone(),
        available_targets: available,
        presigned_targets,
        r2,
    }
}

fn normalize_r2_config(
    raw: &RuntimeR2Config,
    allow_private_endpoints: bool,
) -> CoreResult<RuntimeR2Config> {
    let account_id = raw
        .account_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    if let Some(ref acct) = account_id {
        if !acct
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(CoreError::Validation(
                "Cloudflare account_id may contain only ASCII alphanumeric characters, '-' or '_'"
                    .to_string(),
            ));
        }
    }

    let endpoint = {
        let ep = raw.endpoint.trim();
        if !ep.is_empty() {
            ep.trim_end_matches('/').to_string()
        } else if let Some(ref acct) = account_id {
            format!("https://{acct}.r2.cloudflarestorage.com")
        } else {
            return Err(CoreError::Validation(
                "provide either Cloudflare Account ID or R2 Endpoint URL".to_string(),
            ));
        }
    };
    validate_webhook_target_url("r2.endpoint", &endpoint, allow_private_endpoints)?;
    if !allow_private_endpoints && !endpoint.starts_with("https://") {
        return Err(CoreError::Validation(
            "r2.endpoint must start with 'https://'".to_string(),
        ));
    }

    let bucket = raw.bucket.trim().to_string();
    if bucket.is_empty() {
        return Err(CoreError::Validation("r2.bucket must not be empty".into()));
    }
    let region = {
        let r = raw.region.trim();
        if r.is_empty() {
            "auto".to_string()
        } else {
            r.to_string()
        }
    };
    let access_key_id = raw.access_key_id.trim().to_string();
    let secret_access_key = raw.secret_access_key.trim().to_string();
    if access_key_id.is_empty() || secret_access_key.is_empty() {
        return Err(CoreError::Validation(
            "r2.access_key_id and r2.secret_access_key must not be empty".to_string(),
        ));
    }

    let public_base_url = raw
        .public_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|u| {
            let trimmed = u.trim_end_matches('/');
            validate_webhook_target_url("r2.public_base_url", trimmed, allow_private_endpoints)?;
            Ok::<String, CoreError>(trimmed.to_string())
        })
        .transpose()?;

    Ok(RuntimeR2Config {
        account_id,
        endpoint,
        bucket,
        region,
        access_key_id,
        secret_access_key,
        public_base_url,
        delete_raw_after_ready: raw.delete_raw_after_ready,
    })
}

fn build_r2_storage(
    raw: &RuntimeR2Config,
    allow_private_endpoints: bool,
) -> CoreResult<(RuntimeR2Config, OpenDalStorage)> {
    let normalized = normalize_r2_config(raw, allow_private_endpoints)?;
    let storage = OpenDalStorage::from_s3_credentials(
        &normalized.bucket,
        &normalized.region,
        &normalized.endpoint,
        &normalized.access_key_id,
        &normalized.secret_access_key,
        normalized.public_base_url.as_deref(),
    )?;
    Ok((normalized, storage))
}

async fn probe_r2_roundtrip(storage: &OpenDalStorage) -> CoreResult<u64> {
    let started = Instant::now();
    let probe_key = format!("_stream_probe/{}.txt", new_id());
    let payload = Bytes::from_static(b"stream-r2-connectivity-probe");

    storage.put_bytes(&probe_key, payload.clone()).await?;
    let mut reader = storage.open_read(&probe_key, None).await?;
    let mut fetched = Vec::with_capacity(payload.len());
    while let Some(chunk) = reader.next().await {
        fetched.extend_from_slice(&chunk?);
    }
    let delete_res = storage.delete_prefix(&probe_key).await;

    if fetched != payload.as_ref() {
        return Err(CoreError::Storage(
            "R2 probe read back mismatched payload".to_string(),
        ));
    }
    delete_res?;
    Ok(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    fn sample_cfg(endpoint: &str) -> RuntimeR2Config {
        RuntimeR2Config {
            account_id: Some("acct12345".into()),
            endpoint: endpoint.into(),
            bucket: "my-video-bucket".into(),
            region: String::new(),
            access_key_id: "AKIA1234567890WXYZ".into(),
            secret_access_key: "super-secret-value-987654".into(),
            public_base_url: Some("https://cdn.example.com/".into()),
            delete_raw_after_ready: false,
        }
    }

    #[test]
    fn normalize_r2_config_derives_endpoint_and_rejects_ssrf() {
        let mut derived = sample_cfg("");
        let normalized = normalize_r2_config(&derived, false).expect("derived endpoint");
        assert_eq!(
            normalized.endpoint,
            "https://acct12345.r2.cloudflarestorage.com"
        );
        assert_eq!(normalized.region, "auto");
        assert_eq!(
            normalized.public_base_url.as_deref(),
            Some("https://cdn.example.com")
        );

        derived.endpoint = "http://acct12345.r2.cloudflarestorage.com".into();
        let err = normalize_r2_config(&derived, false).unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));

        derived.endpoint = "https://127.0.0.1:9000".into();
        let err = normalize_r2_config(&derived, false).unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));

        derived.endpoint = "https://169.254.169.254/latest".into();
        let err = normalize_r2_config(&derived, false).unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));
    }

    #[tokio::test]
    async fn runtime_resolver_persists_masked_status_and_preserves_local_target() {
        let dir = TempDir::new().unwrap();
        let local_root = dir.path().join("storage");
        let persist_path = dir.path().join("r2-runtime.json");
        let local_cfg = stream_core::StorageConfig {
            backend: StorageBackendKind::Local,
            local_root: local_root.to_string_lossy().into_owned(),
            ..stream_core::StorageConfig::default()
        };
        let local_op = Arc::new(OpenDalStorage::from_config(&local_cfg).await.unwrap());

        let resolver = RuntimeStorageResolver::with_options(
            StorageBackendKind::Local,
            local_op.clone(),
            Some(persist_path.clone()),
            false,
        )
        .await;

        assert_eq!(resolver.default_upload_location(), "local");
        assert!(resolver.resolve("local").is_ok());
        assert!(resolver.resolve("r2").is_err());

        // Inject pre-persisted R2 state on disk to verify reload + masking without network I/O.
        let persisted = PersistedR2State {
            config: normalize_r2_config(&sample_cfg(""), false).unwrap(),
            active_upload_target: "r2".to_string(),
            last_verified_at: Some(Utc::now()),
        };
        tokio::fs::write(
            &persist_path,
            serde_json::to_vec_pretty(&persisted).unwrap(),
        )
        .await
        .unwrap();

        let reloaded = RuntimeStorageResolver::with_options(
            StorageBackendKind::Local,
            local_op,
            Some(persist_path.clone()),
            false,
        )
        .await;
        let status = reloaded.status();
        assert_eq!(status.default_backend, "local");
        assert_eq!(status.active_upload_target, "r2");
        assert_eq!(status.available_targets, vec!["local", "r2"]);
        assert!(status.r2.configured);
        assert_eq!(status.r2.bucket.as_deref(), Some("my-video-bucket"));
        assert_eq!(
            status.r2.access_key_id_masked.as_deref(),
            Some("AKIA...WXYZ")
        );
        assert!(reloaded.resolve("local").is_ok());
        assert!(reloaded.resolve("r2").is_ok());

        let switched = reloaded.set_active_upload_target("local").await.unwrap();
        assert_eq!(switched.active_upload_target, "local");

        let cleared = reloaded.clear_r2().await.unwrap();
        assert!(!cleared.r2.configured);
        assert_eq!(cleared.active_upload_target, "local");
        assert_eq!(cleared.available_targets, vec!["local"]);
        assert!(!persist_path.exists());
    }
}
