//! Cluster-shared DB-backed [`StorageResolver`] + [`StorageProfileRegistry`] eliminating
//! single-node split-brain across API and Worker replicas and supporting per-tenant BYOS.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use stream_core::{
    manifest::normalize_profile_delivery_options, mask_secret, new_id, validate_webhook_target_url,
    ClusterControlBus, ClusterEvent, CoreError, CoreResult, EncryptedSecret, MetadataStore,
    R2StatusSummary, RuntimeR2Config, SecretCipher, StorageBackend, StorageBackendKind,
    StorageDeliveryHints, StorageProfileInput, StorageProfileRecord, StorageProfileRegistry,
    StorageProfileSettingsPatch, StorageProfileSummary, StorageResolver, StorageRuntimeStatus,
    TenantScope,
};
use tracing::{info, warn};

use crate::{OpenDalStorage, StorageProviderFactory};

const PROFILE_ID_MAX_LEN: usize = 64;
const LEGACY_R2_CIPHER_CONTEXT: &str = "r2_runtime:secret_access_key";
const DEFAULT_MAX_CACHED_PROFILE_BACKENDS: usize = 128;

type ValidatedProfileParts = (
    String,
    String,
    RuntimeR2Config,
    OpenDalStorage,
    (Option<String>, Option<String>, Option<u64>),
);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProfileConfigJson {
    pub account_id: Option<String>,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub upload_mode: Option<String>,
    #[serde(default)]
    pub edge_delivery: Option<String>,
    #[serde(default)]
    pub signed_url_ttl_secs: Option<u64>,
    #[serde(default)]
    pub delete_raw_after_ready: bool,
    pub access_key_id: String,
}

impl ProfileConfigJson {
    fn from_normalized(
        normalized: &RuntimeR2Config,
        upload_mode: Option<String>,
        edge_delivery: Option<String>,
        signed_url_ttl_secs: Option<u64>,
    ) -> Self {
        Self {
            account_id: normalized.account_id.clone(),
            endpoint: normalized.endpoint.clone(),
            bucket: normalized.bucket.clone(),
            region: normalized.region.clone(),
            public_base_url: normalized.public_base_url.clone(),
            upload_mode,
            edge_delivery,
            signed_url_ttl_secs,
            delete_raw_after_ready: normalized.delete_raw_after_ready,
            access_key_id: normalized.access_key_id.clone(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct LegacyPersistedR2Config {
    pub account_id: Option<String>,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    #[serde(default)]
    pub secret_access_key: Option<String>,
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub delete_raw_after_ready: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct LegacyPersistedR2State {
    config: LegacyPersistedR2Config,
    #[serde(default)]
    encrypted_secret_access_key: Option<EncryptedSecret>,
    active_upload_target: String,
    last_verified_at: Option<DateTime<Utc>>,
}

#[derive(Clone)]
struct CachedProfileMeta {
    record: StorageProfileRecord,
    cfg: ProfileConfigJson,
    summary: StorageProfileSummary,
}

#[derive(Clone)]
struct CachedBackendEntry {
    version: i64,
    updated_at: DateTime<Utc>,
    config_json: String,
    encrypted_secrets_json: Option<String>,
    backend: Arc<dyn StorageBackend>,
}

struct ProfileBackendLru {
    max_entries: usize,
    entries: HashMap<String, CachedBackendEntry>,
    order: VecDeque<String>,
}

impl ProfileBackendLru {
    fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn touch(&mut self, id: &str) {
        self.order.retain(|existing| existing != id);
        self.order.push_back(id.to_string());
    }

    fn get_if_fresh(&mut self, record: &StorageProfileRecord) -> Option<Arc<dyn StorageBackend>> {
        let hit = self.entries.get(&record.id).and_then(|entry| {
            if entry.version == record.version
                && entry.updated_at == record.updated_at
                && entry.config_json == record.config_json
                && entry.encrypted_secrets_json == record.encrypted_secrets_json
            {
                Some(Arc::clone(&entry.backend))
            } else {
                None
            }
        });
        if hit.is_some() {
            self.touch(&record.id);
        }
        hit
    }

    fn insert(&mut self, record: &StorageProfileRecord, backend: Arc<dyn StorageBackend>) {
        let entry = CachedBackendEntry {
            version: record.version,
            updated_at: record.updated_at,
            config_json: record.config_json.clone(),
            encrypted_secrets_json: record.encrypted_secrets_json.clone(),
            backend,
        };
        self.entries.insert(record.id.clone(), entry);
        self.touch(&record.id);
        while self.entries.len() > self.max_entries {
            if let Some(evict_id) = self.order.pop_front() {
                self.entries.remove(&evict_id);
            } else {
                break;
            }
        }
    }

    fn retain_matching(&mut self, active: &BTreeMap<String, CachedProfileMeta>) {
        self.entries.retain(|id, entry| {
            active.get(id).is_some_and(|meta| {
                meta.record.enabled
                    && entry.version == meta.record.version
                    && entry.updated_at == meta.record.updated_at
                    && entry.config_json == meta.record.config_json
                    && entry.encrypted_secrets_json == meta.record.encrypted_secrets_json
            })
        });
        self.order.retain(|id| self.entries.contains_key(id));
    }
}

#[derive(Default)]
struct ClusterCache {
    profiles: BTreeMap<String, CachedProfileMeta>,
    global_default_id: Option<String>,
    tenant_defaults: HashMap<String, String>,
}

/// DB-backed multi-pod [`StorageResolver`] and [`StorageProfileRegistry`].
pub struct ClusterStorageResolver {
    default_backend: StorageBackendKind,
    primary: Arc<dyn StorageBackend>,
    metadata: Arc<dyn MetadataStore>,
    cipher: Arc<dyn SecretCipher>,
    control_bus: Option<Arc<dyn ClusterControlBus>>,
    allow_private_endpoints: bool,
    allow_plaintext_dev_secrets: bool,
    cache_initialized: AtomicBool,
    cache: RwLock<ClusterCache>,
    backend_lru: StdMutex<ProfileBackendLru>,
}

impl ClusterStorageResolver {
    /// Constructs a [`ClusterStorageResolver`], migrating any legacy `r2-runtime.json` file
    /// once into encrypted `storage_profiles`, then hydrating the in-memory profile cache.
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        default_backend: StorageBackendKind,
        primary: Arc<dyn StorageBackend>,
        metadata: Arc<dyn MetadataStore>,
        cipher: Arc<dyn SecretCipher>,
        control_bus: Option<Arc<dyn ClusterControlBus>>,
        legacy_r2_path: Option<PathBuf>,
        allow_private_endpoints: bool,
        allow_plaintext_dev_secrets: bool,
    ) -> CoreResult<Self> {
        let resolver = Self {
            default_backend,
            primary,
            metadata,
            cipher,
            control_bus,
            allow_private_endpoints,
            allow_plaintext_dev_secrets,
            cache_initialized: AtomicBool::new(false),
            cache: RwLock::new(ClusterCache::default()),
            backend_lru: StdMutex::new(ProfileBackendLru::new(DEFAULT_MAX_CACHED_PROFILE_BACKENDS)),
        };

        if let Some(ref path) = legacy_r2_path {
            resolver.migrate_legacy_r2_file(path).await;
        }
        resolver.sync_from_store().await?;
        Ok(resolver)
    }

    /// Configures the bounded LRU capacity of instantiated [`StorageBackend`] clients.
    pub fn with_max_cached_backends(self, max_entries: usize) -> Self {
        {
            let mut lru = self.backend_lru.lock().unwrap_or_else(|p| p.into_inner());
            lru.max_entries = max_entries.max(1);
            while lru.entries.len() > lru.max_entries {
                if let Some(evict_id) = lru.order.pop_front() {
                    lru.entries.remove(&evict_id);
                } else {
                    break;
                }
            }
        }
        self
    }

    async fn migrate_legacy_r2_file(&self, path: &std::path::Path) {
        let Ok(raw) = tokio::fs::read_to_string(path).await else {
            return;
        };
        match self.metadata.get_storage_profile("r2").await {
            Ok(Some(_)) => return,
            Ok(None) => {}
            Err(err) => {
                warn!(error = %err, "failed checking existing 'r2' storage profile before legacy migration");
                return;
            }
        }
        let Ok(saved) = serde_json::from_str::<LegacyPersistedR2State>(&raw) else {
            warn!(path = %path.display(), "ignoring unreadable legacy r2-runtime.json during migration");
            return;
        };
        let secret_res = match (
            &saved.encrypted_secret_access_key,
            &saved.config.secret_access_key,
        ) {
            (Some(blob), _) => match self.cipher.decrypt(LEGACY_R2_CIPHER_CONTEXT, blob).await {
                Ok(bytes) => String::from_utf8(bytes).map_err(|err| {
                    CoreError::Validation(format!("invalid UTF-8 legacy R2 secret: {err}"))
                }),
                Err(err) => Err(err),
            },
            (None, Some(plain)) if !plain.trim().is_empty() => Ok(plain.clone()),
            _ => Err(CoreError::Validation(
                "legacy r2-runtime.json contains no secret".into(),
            )),
        };

        let Ok(secret_access_key) = secret_res else {
            warn!(path = %path.display(), "failed to decrypt legacy r2-runtime.json; skipping migration");
            return;
        };

        let input = StorageProfileInput {
            id: "r2".to_string(),
            tenant_id: None,
            provider: "r2".to_string(),
            account_id: saved.config.account_id,
            endpoint: saved.config.endpoint,
            bucket: saved.config.bucket,
            region: saved.config.region,
            access_key_id: saved.config.access_key_id,
            secret_access_key,
            public_base_url: saved.config.public_base_url,
            delete_raw_after_ready: saved.config.delete_raw_after_ready,
            is_default_upload: saved.active_upload_target == "r2",
            enabled: true,
            ..Default::default()
        };

        match self
            .persist_profile_record(input, None, saved.last_verified_at)
            .await
        {
            Ok(_) => {
                let bak = path.with_extension("json.migrated.bak");
                if let Err(err) = tokio::fs::rename(path, &bak).await {
                    warn!(error = %err, "migrated r2-runtime.json to storage_profiles but failed renaming backup file");
                } else {
                    info!(
                        backup = %bak.display(),
                        "migrated legacy r2-runtime.json into encrypted storage_profiles table"
                    );
                }
            }
            Err(err) => {
                warn!(error = %err, "failed migrating legacy r2-runtime.json into storage_profiles");
            }
        }
    }

    fn ensure_cipher_can_persist(&self) -> CoreResult<()> {
        if self.cipher.provider_name() == "noop_dev" && !self.allow_plaintext_dev_secrets {
            return Err(CoreError::Validation(
                "refusing to persist storage profile secret with NoopDevCipher without STREAM_MASTER_KEY or allow_plaintext_dev_secrets = true"
                    .into(),
            ));
        }
        Ok(())
    }

    fn validate_profile_input(
        &self,
        input: &StorageProfileInput,
    ) -> CoreResult<ValidatedProfileParts> {
        let trimmed_id = normalize_profile_id(&input.id)?;
        if trimmed_id == "r2" && normalize_opt_tenant(input.tenant_id.as_deref()).is_some() {
            return Err(CoreError::Validation(
                "'r2' profile id is reserved for global runtime storage; choose a tenant-scoped id"
                    .into(),
            ));
        }
        let id = trimmed_id;
        let provider = normalize_provider(&input.provider)?;
        let delivery = normalize_profile_delivery_options(
            &id,
            input.upload_mode.as_deref(),
            input.edge_delivery.as_deref(),
            input.signed_url_ttl_secs,
        )?;
        let normalized = normalize_profile_credentials(input, self.allow_private_endpoints)?;
        let backend = StorageProviderFactory::build_profile_backend(
            &provider,
            &normalized.bucket,
            &normalized.region,
            &normalized.endpoint,
            &normalized.access_key_id,
            &normalized.secret_access_key,
            normalized.public_base_url.as_deref(),
            self.allow_private_endpoints,
        )?;
        Ok((id, provider, normalized, backend, delivery))
    }

    async fn prepare_profile_patch_record(
        &self,
        id: &str,
        patch: StorageProfileSettingsPatch,
        actor_tenant: Option<&str>,
    ) -> CoreResult<(StorageProfileRecord, i64)> {
        let id_norm = normalize_profile_id(id)?;
        let Some(existing) = self.metadata.get_storage_profile(&id_norm).await? else {
            return Err(CoreError::NotFound(format!("storage profile '{id_norm}'")));
        };
        if let Some(caller_tid) = normalize_opt_tenant(actor_tenant) {
            if existing.tenant_id.as_deref() != Some(caller_tid.as_str()) {
                return Err(CoreError::Forbidden(format!(
                    "cannot update storage profile '{id_norm}' outside your tenant scope"
                )));
            }
        }

        let cfg: ProfileConfigJson =
            serde_json::from_str(&existing.config_json).map_err(|err| {
                CoreError::Validation(format!(
                    "invalid config_json on storage profile '{id_norm}': {err}"
                ))
            })?;
        let secret_access_key = self.decrypt_profile_secret(&existing).await?;

        let provider = match patch
            .provider
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(p) => normalize_provider(p)?,
            None => existing.provider.clone(),
        };
        let account_id = match patch.account_id {
            Some(acct) => normalize_opt_tenant(Some(&acct)),
            None => cfg.account_id.clone(),
        };
        let endpoint = patch
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or(cfg.endpoint);
        let bucket = patch
            .bucket
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or(cfg.bucket);
        let region = patch
            .region
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or(cfg.region);
        let public_base_url = match patch.public_base_url {
            Some(url) => normalize_opt_tenant(Some(&url)),
            None => cfg.public_base_url,
        };
        let raw_upload_mode = match patch.upload_mode {
            Some(u) => Some(u),
            None => cfg.upload_mode,
        };
        let raw_edge_delivery = match patch.edge_delivery {
            Some(e) => Some(e),
            None => cfg.edge_delivery,
        };
        let raw_signed_url_ttl = patch.signed_url_ttl_secs.or(cfg.signed_url_ttl_secs);
        let (upload_mode, edge_delivery, signed_url_ttl_secs) = normalize_profile_delivery_options(
            &id_norm,
            raw_upload_mode.as_deref(),
            raw_edge_delivery.as_deref(),
            raw_signed_url_ttl,
        )?;
        let delete_raw_after_ready = patch
            .delete_raw_after_ready
            .unwrap_or(cfg.delete_raw_after_ready);
        let is_default_upload = patch
            .is_default_upload
            .unwrap_or(existing.is_default_upload);
        let enabled = patch.enabled.unwrap_or(existing.enabled);

        let merged_input = StorageProfileInput {
            id: id_norm.clone(),
            tenant_id: existing.tenant_id.clone(),
            provider: provider.clone(),
            account_id,
            endpoint,
            bucket,
            region,
            access_key_id: cfg.access_key_id.clone(),
            secret_access_key,
            public_base_url,
            upload_mode: upload_mode.clone(),
            edge_delivery: edge_delivery.clone(),
            signed_url_ttl_secs,
            delete_raw_after_ready,
            is_default_upload,
            enabled,
        };
        let normalized =
            normalize_profile_credentials(&merged_input, self.allow_private_endpoints)?;
        // Validate and ensure the runtime StorageBackend builds cleanly before persisting.
        let _rebuilt_backend = StorageProviderFactory::build_profile_backend(
            &provider,
            &normalized.bucket,
            &normalized.region,
            &normalized.endpoint,
            &normalized.access_key_id,
            &normalized.secret_access_key,
            normalized.public_base_url.as_deref(),
            self.allow_private_endpoints,
        )?;

        let updated_cfg = ProfileConfigJson::from_normalized(
            &normalized,
            upload_mode,
            edge_delivery,
            signed_url_ttl_secs,
        );
        let cfg_str = serde_json::to_string(&updated_cfg).map_err(|err| {
            CoreError::External(format!("failed to serialize storage profile config: {err}"))
        })?;
        let record = StorageProfileRecord {
            id: id_norm,
            tenant_id: existing.tenant_id,
            provider,
            config_json: cfg_str,
            encrypted_secrets_json: existing.encrypted_secrets_json,
            is_default_upload,
            enabled,
            version: existing.version,
            last_verified_at: existing.last_verified_at,
            created_at: existing.created_at,
            updated_at: Utc::now(),
        };
        Ok((record, existing.version))
    }

    async fn persist_profile_record(
        &self,
        input: StorageProfileInput,
        expected_version: Option<i64>,
        verified_at: Option<DateTime<Utc>>,
    ) -> CoreResult<StorageProfileRecord> {
        self.ensure_cipher_can_persist()?;
        let (id, provider, normalized, backend, (upload_mode, edge_delivery, signed_url_ttl_secs)) =
            self.validate_profile_input(&input)?;
        let cfg_json = ProfileConfigJson::from_normalized(
            &normalized,
            upload_mode,
            edge_delivery,
            signed_url_ttl_secs,
        );
        let cfg_str = serde_json::to_string(&cfg_json).map_err(|err| {
            CoreError::External(format!("failed to serialize storage profile config: {err}"))
        })?;
        let aad_ctx = profile_aad_context(&id);
        let sealed = self
            .cipher
            .encrypt(&aad_ctx, normalized.secret_access_key.as_bytes())
            .await?;
        let sealed_str = serde_json::to_string(&sealed).map_err(|err| {
            CoreError::External(format!(
                "failed to serialize encrypted secret envelope: {err}"
            ))
        })?;

        let now = Utc::now();
        let record = StorageProfileRecord {
            id: id.clone(),
            tenant_id: normalize_opt_tenant(input.tenant_id.as_deref()),
            provider,
            config_json: cfg_str,
            encrypted_secrets_json: Some(sealed_str),
            is_default_upload: input.is_default_upload,
            enabled: input.enabled,
            version: 1,
            last_verified_at: verified_at,
            created_at: now,
            updated_at: now,
        };
        let saved = self
            .save_and_sync_profile(&record, expected_version)
            .await?;
        if saved.enabled {
            let backend_arc: Arc<dyn StorageBackend> = Arc::new(backend);
            self.backend_lru
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(&saved, backend_arc);
        }
        Ok(saved)
    }

    async fn save_and_sync_profile(
        &self,
        record: &StorageProfileRecord,
        expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileRecord> {
        let saved = self
            .metadata
            .upsert_storage_profile(record, expected_version)
            .await?;
        self.sync_from_store().await?;
        if let Some(ref bus) = self.control_bus {
            let _ = bus
                .publish(ClusterEvent::StorageProfileChanged {
                    profile_id: saved.id.clone(),
                    version: saved.version,
                })
                .await;
        }
        Ok(saved)
    }

    fn cached_summary(&self, id: &str) -> CoreResult<StorageProfileSummary> {
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        guard
            .profiles
            .get(id)
            .map(|l| l.summary.clone())
            .ok_or_else(|| CoreError::External("profile disappeared after persistence".into()))
    }

    async fn decrypt_profile_secret(&self, record: &StorageProfileRecord) -> CoreResult<String> {
        let secrets_raw = record.encrypted_secrets_json.as_deref().ok_or_else(|| {
            CoreError::Validation(format!(
                "storage profile '{}' has missing encrypted_secrets_json",
                record.id
            ))
        })?;
        let blob: EncryptedSecret = serde_json::from_str(secrets_raw).map_err(|err| {
            CoreError::Validation(format!(
                "invalid encrypted_secrets_json on storage profile '{}': {err}",
                record.id
            ))
        })?;
        let aad_ctx = profile_aad_context(&record.id);
        let secret_bytes = self.cipher.decrypt(&aad_ctx, &blob).await?;
        String::from_utf8(secret_bytes).map_err(|err| {
            CoreError::Validation(format!(
                "decrypted secret for '{}' is not UTF-8: {err}",
                record.id
            ))
        })
    }

    fn resolve_inner(
        &self,
        location: &str,
        tenant_id: Option<&str>,
        enforce_tenant: bool,
    ) -> CoreResult<Arc<dyn StorageBackend>> {
        let normalized = location.trim().to_ascii_lowercase();
        let default_loc = self.default_backend.as_str();
        if normalized.is_empty() || normalized == default_loc {
            return Ok(Arc::clone(&self.primary));
        }

        let meta_opt = {
            let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
            guard.profiles.get(&normalized).cloned()
        };

        if let Some(meta) = meta_opt {
            if !meta.record.enabled {
                return Err(CoreError::Validation(format!(
                    "storage profile '{normalized}' is disabled"
                )));
            }
            if enforce_tenant {
                if let Some(owner) = meta.record.tenant_id.as_deref() {
                    let caller = tenant_id.map(str::trim).filter(|s| !s.is_empty());
                    if caller != Some(owner) {
                        return Err(CoreError::Forbidden(format!(
                            "storage profile '{normalized}' belongs to another tenant"
                        )));
                    }
                }
            }
            if let Some(cached) = self
                .backend_lru
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get_if_fresh(&meta.record)
            {
                return Ok(cached);
            }

            let backend = self.decrypt_and_build_backend_sync(&meta)?;
            self.backend_lru
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(&meta.record, Arc::clone(&backend));
            return Ok(backend);
        }

        if normalized == "r2" {
            return Err(CoreError::Validation(
                "Cloudflare R2 is not configured; connect R2 in Settings/Storage to store or stream R2 videos"
                    .to_string(),
            ));
        }
        Err(CoreError::Validation(format!(
            "unsupported or unconfigured storage location '{location}' on server with default '{default_loc}'"
        )))
    }

    fn decrypt_and_build_backend_sync(
        &self,
        meta: &CachedProfileMeta,
    ) -> CoreResult<Arc<dyn StorageBackend>> {
        block_on_storage_future(async {
            let secret_str =
                zeroize::Zeroizing::new(self.decrypt_profile_secret(&meta.record).await?);
            let storage = StorageProviderFactory::build_profile_backend(
                &meta.record.provider,
                &meta.cfg.bucket,
                &meta.cfg.region,
                &meta.cfg.endpoint,
                &meta.cfg.access_key_id,
                secret_str.as_str(),
                meta.cfg.public_base_url.as_deref(),
                self.allow_private_endpoints,
            )?;
            Ok(Arc::new(storage) as Arc<dyn StorageBackend>)
        })
    }
}

#[async_trait]
impl StorageResolver for ClusterStorageResolver {
    fn default_upload_location(&self) -> String {
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        guard
            .global_default_id
            .clone()
            .unwrap_or_else(|| self.default_backend.as_str().to_string())
    }

    fn default_upload_location_for_tenant(&self, tenant_id: Option<&str>) -> String {
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        if let Some(tid) = tenant_id.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(id) = guard.tenant_defaults.get(tid) {
                return id.clone();
            }
        }
        guard
            .global_default_id
            .clone()
            .unwrap_or_else(|| self.default_backend.as_str().to_string())
    }

    fn resolve(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
        self.resolve_for_tenant(location, None)
    }

    fn resolve_for_tenant(
        &self,
        location: &str,
        tenant_id: Option<&str>,
    ) -> CoreResult<Arc<dyn StorageBackend>> {
        self.resolve_inner(location, tenant_id, true)
    }

    fn resolve_internal(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
        self.resolve_inner(location, None, false)
    }

    fn active_storage_origins(&self) -> Vec<String> {
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        let mut out = Vec::new();
        for loaded in guard.profiles.values() {
            if !loaded.record.enabled {
                continue;
            }
            if let Some(ref pub_url) = loaded.cfg.public_base_url {
                out.push(pub_url.clone());
            }
            if !loaded.cfg.endpoint.trim().is_empty() {
                out.push(loaded.cfg.endpoint.clone());
            }
        }
        out
    }

    async fn sync_from_store(&self) -> CoreResult<()> {
        let rows = self.metadata.list_storage_profiles().await?;
        let mut next = ClusterCache::default();

        for record in rows {
            let cfg: ProfileConfigJson = match serde_json::from_str(&record.config_json) {
                Ok(parsed) => parsed,
                Err(err) => {
                    warn!(profile_id = %record.id, error = %err, "ignoring corrupt config_json on storage profile");
                    continue;
                }
            };

            let summary = StorageProfileSummary {
                id: record.id.clone(),
                tenant_id: record.tenant_id.clone(),
                provider: record.provider.clone(),
                bucket: Some(cfg.bucket.clone()),
                endpoint: Some(cfg.endpoint.clone()),
                region: Some(cfg.region.clone()),
                public_base_url: cfg.public_base_url.clone(),
                upload_mode: cfg.upload_mode.clone(),
                edge_delivery: cfg.edge_delivery.clone(),
                signed_url_ttl_secs: cfg.signed_url_ttl_secs,
                delete_raw_after_ready: cfg.delete_raw_after_ready,
                access_key_id_masked: Some(mask_secret(&cfg.access_key_id)),
                is_default_upload: record.is_default_upload,
                enabled: record.enabled,
                version: record.version,
                last_verified_at: record.last_verified_at,
                created_at: record.created_at,
                updated_at: record.updated_at,
            };

            if record.enabled && record.is_default_upload {
                if let Some(ref tid) = record.tenant_id {
                    next.tenant_defaults.insert(tid.clone(), record.id.clone());
                } else {
                    next.global_default_id = Some(record.id.clone());
                }
            }

            next.profiles.insert(
                record.id.clone(),
                CachedProfileMeta {
                    record,
                    cfg,
                    summary,
                },
            );
        }

        {
            let mut lru = self.backend_lru.lock().unwrap_or_else(|p| p.into_inner());
            lru.retain_matching(&next.profiles);
        }
        let mut guard = self.cache.write().unwrap_or_else(|p| p.into_inner());
        *guard = next;
        self.cache_initialized.store(true, Ordering::Release);
        Ok(())
    }

    fn as_profile_registry(&self) -> Option<&dyn StorageProfileRegistry> {
        Some(self)
    }

    fn secret_cipher(&self) -> Option<Arc<dyn SecretCipher>> {
        Some(Arc::clone(&self.cipher))
    }

    fn status(&self) -> StorageRuntimeStatus {
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        let default_str = self.default_backend.as_str().to_string();
        let active_target = guard
            .global_default_id
            .clone()
            .unwrap_or_else(|| default_str.clone());

        let mut available = vec![default_str.clone()];
        let mut presigned = Vec::new();
        if self.default_backend == StorageBackendKind::S3 {
            presigned.push(default_str.clone());
        }
        for (id, loaded) in &guard.profiles {
            if loaded.record.enabled && loaded.record.tenant_id.is_none() {
                available.push(id.clone());
                presigned.push(id.clone());
            }
        }
        let r2 = match guard.profiles.get("r2") {
            Some(loaded) => R2StatusSummary {
                configured: true,
                bucket: Some(loaded.cfg.bucket.clone()),
                endpoint: Some(loaded.cfg.endpoint.clone()),
                region: Some(loaded.cfg.region.clone()),
                public_base_url: loaded.cfg.public_base_url.clone(),
                access_key_id_masked: Some(mask_secret(&loaded.cfg.access_key_id)),
                delete_raw_after_ready: loaded.cfg.delete_raw_after_ready,
                last_verified_at: loaded.record.last_verified_at,
            },
            None => R2StatusSummary::default(),
        };

        StorageRuntimeStatus {
            default_backend: default_str,
            active_upload_target: active_target,
            available_targets: available,
            presigned_targets: presigned,
            r2,
        }
    }

    fn delete_raw_after_ready(&self, location: &str) -> Option<bool> {
        let normalized = location.trim().to_ascii_lowercase();
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        guard
            .profiles
            .get(&normalized)
            .map(|p| p.cfg.delete_raw_after_ready)
    }

    fn profile_delivery_hints(&self, location: &str) -> Option<StorageDeliveryHints> {
        let normalized = location.trim().to_ascii_lowercase();
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        guard
            .profiles
            .get(&normalized)
            .map(|p| StorageDeliveryHints {
                upload_mode: p.cfg.upload_mode.clone(),
                edge_delivery: p.cfg.edge_delivery.clone(),
                signed_url_ttl_secs: p.cfg.signed_url_ttl_secs,
                public_base_url: p.cfg.public_base_url.clone(),
            })
    }

    async fn set_active_upload_target(&self, target: &str) -> CoreResult<StorageRuntimeStatus> {
        let normalized = target.trim().to_ascii_lowercase();
        let default_loc = self.default_backend.as_str().to_string();

        if normalized == default_loc {
            let existing = self.metadata.list_storage_profiles().await?;
            for prof in existing {
                if prof.tenant_id.is_none() && prof.is_default_upload {
                    let mut cleared = prof.clone();
                    cleared.is_default_upload = false;
                    cleared.updated_at = Utc::now();
                    let updated = self
                        .metadata
                        .upsert_storage_profile(&cleared, Some(prof.version))
                        .await?;
                    if let Some(ref bus) = self.control_bus {
                        let _ = bus
                            .publish(ClusterEvent::StorageProfileChanged {
                                profile_id: updated.id,
                                version: updated.version,
                            })
                            .await;
                    }
                }
            }
            self.sync_from_store().await?;
            return Ok(self.status());
        }

        let Some(prof) = self.metadata.get_storage_profile(&normalized).await? else {
            return Err(CoreError::Validation(format!(
                "unknown upload target '{target}' (expected '{default_loc}' or configured profile)"
            )));
        };
        if prof.tenant_id.is_some() {
            return Err(CoreError::Forbidden(
                "cannot make a tenant-scoped BYOS profile the global default upload target".into(),
            ));
        }
        let updated = self
            .metadata
            .set_default_storage_profile(&normalized, None)
            .await?;
        self.sync_from_store().await?;
        if let Some(ref bus) = self.control_bus {
            let _ = bus
                .publish(ClusterEvent::StorageProfileChanged {
                    profile_id: updated.id,
                    version: updated.version,
                })
                .await;
        }
        Ok(self.status())
    }

    async fn test_r2_connection(&self, cfg: &RuntimeR2Config) -> CoreResult<u64> {
        let input = r2_cfg_to_input("r2", cfg, false);
        self.test_profile_connection(&input).await
    }

    async fn configure_r2(
        &self,
        cfg: RuntimeR2Config,
        make_active: bool,
    ) -> CoreResult<StorageRuntimeStatus> {
        let input = r2_cfg_to_input("r2", &cfg, make_active);
        let _ = self.upsert_profile(input, None).await?;
        Ok(self.status())
    }

    async fn clear_r2(&self) -> CoreResult<StorageRuntimeStatus> {
        let deleted = self.metadata.delete_storage_profile("r2").await?;
        self.sync_from_store().await?;
        if deleted {
            if let Some(ref bus) = self.control_bus {
                let _ = bus
                    .publish(ClusterEvent::StorageProfileChanged {
                        profile_id: "r2".to_string(),
                        version: 0,
                    })
                    .await;
            }
        }
        Ok(self.status())
    }
}

#[async_trait]
impl StorageProfileRegistry for ClusterStorageResolver {
    async fn list_profiles(
        &self,
        scope: &TenantScope,
        auth_enforced: bool,
    ) -> CoreResult<Vec<StorageProfileSummary>> {
        if !self.cache_initialized.load(Ordering::Acquire) {
            self.sync_from_store().await?;
        }
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        let is_admin = !auth_enforced || scope.is_global_admin();
        let caller_tid = scope.tenant_id.as_deref();

        Ok(guard
            .profiles
            .values()
            .filter(|loaded| {
                is_admin
                    || loaded.record.tenant_id.is_none()
                    || loaded.record.tenant_id.as_deref() == caller_tid
            })
            .map(|loaded| {
                let mut sum = loaded.summary.clone();
                if auth_enforced && !scope.is_global_admin() && sum.tenant_id.is_none() {
                    sum.bucket = None;
                    sum.endpoint = None;
                    sum.region = None;
                    sum.public_base_url = None;
                    sum.access_key_id_masked = None;
                }
                sum
            })
            .collect())
    }

    async fn upsert_profile(
        &self,
        input: StorageProfileInput,
        expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileSummary> {
        let _ = self.test_profile_connection(&input).await?;
        let saved = self
            .persist_profile_record(input, expected_version, Some(Utc::now()))
            .await?;
        self.cached_summary(&saved.id)
    }

    async fn update_profile_settings(
        &self,
        id: &str,
        patch: StorageProfileSettingsPatch,
        actor_tenant: Option<&str>,
    ) -> CoreResult<StorageProfileSummary> {
        let (record, expected_version) = self
            .prepare_profile_patch_record(id, patch, actor_tenant)
            .await?;
        let saved = self
            .save_and_sync_profile(&record, Some(expected_version))
            .await?;
        self.cached_summary(&saved.id)
    }

    async fn delete_profile(
        &self,
        id: &str,
        scope: &TenantScope,
        auth_enforced: bool,
    ) -> CoreResult<()> {
        let id_norm = normalize_profile_id(id)?;
        let Some(existing) = self.metadata.get_storage_profile(&id_norm).await? else {
            return Err(CoreError::NotFound(format!("storage profile '{id_norm}'")));
        };
        if auth_enforced && !scope.is_global_admin() {
            match (existing.tenant_id.as_deref(), scope.tenant_id.as_deref()) {
                (Some(owner), Some(caller)) if owner == caller => {}
                _ => {
                    return Err(CoreError::Forbidden(format!(
                        "cannot delete storage profile '{id_norm}' outside your tenant scope"
                    )));
                }
            }
        }
        self.metadata.delete_storage_profile(&id_norm).await?;
        self.sync_from_store().await?;
        if let Some(ref bus) = self.control_bus {
            let _ = bus
                .publish(ClusterEvent::StorageProfileChanged {
                    profile_id: id_norm,
                    version: existing.version.saturating_add(1),
                })
                .await;
        }
        Ok(())
    }

    async fn test_profile_connection(&self, input: &StorageProfileInput) -> CoreResult<u64> {
        let (_id, _provider, _normalized, storage, _delivery) =
            self.validate_profile_input(input)?;
        probe_storage_roundtrip(&storage).await
    }

    async fn preflight_profile_input(&self, input: &StorageProfileInput) -> CoreResult<()> {
        self.ensure_cipher_can_persist()?;
        self.validate_profile_input(input).map(|_| ())
    }

    async fn preflight_profile_patch(
        &self,
        id: &str,
        patch: &StorageProfileSettingsPatch,
    ) -> CoreResult<()> {
        self.prepare_profile_patch_record(id, patch.clone(), None)
            .await
            .map(|_| ())
    }

    async fn set_default_profile(
        &self,
        id: &str,
        tenant_id: Option<&str>,
    ) -> CoreResult<StorageProfileSummary> {
        let id_norm = normalize_profile_id(id)?;
        let updated = self
            .metadata
            .set_default_storage_profile(&id_norm, normalize_opt_tenant(tenant_id).as_deref())
            .await?;
        self.sync_from_store().await?;
        if let Some(ref bus) = self.control_bus {
            let _ = bus
                .publish(ClusterEvent::StorageProfileChanged {
                    profile_id: updated.id.clone(),
                    version: updated.version,
                })
                .await;
        }
        let guard = self.cache.read().unwrap_or_else(|p| p.into_inner());
        guard
            .profiles
            .get(&updated.id)
            .map(|l| l.summary.clone())
            .ok_or_else(|| CoreError::NotFound(format!("storage profile '{}'", updated.id)))
    }
}

fn r2_cfg_to_input(id: &str, cfg: &RuntimeR2Config, make_active: bool) -> StorageProfileInput {
    StorageProfileInput {
        id: id.to_string(),
        tenant_id: None,
        provider: "r2".to_string(),
        account_id: cfg.account_id.clone(),
        endpoint: cfg.endpoint.clone(),
        bucket: cfg.bucket.clone(),
        region: cfg.region.clone(),
        access_key_id: cfg.access_key_id.clone(),
        secret_access_key: cfg.secret_access_key.clone(),
        public_base_url: cfg.public_base_url.clone(),
        delete_raw_after_ready: cfg.delete_raw_after_ready,
        is_default_upload: make_active,
        enabled: true,
        ..Default::default()
    }
}

fn profile_aad_context(id: &str) -> String {
    format!("storage_profile:{id}")
}

fn normalize_opt_tenant(tenant_id: Option<&str>) -> Option<String> {
    tenant_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn normalize_profile_id(raw: &str) -> CoreResult<String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() || trimmed.len() > PROFILE_ID_MAX_LEN {
        return Err(CoreError::Validation(format!(
            "storage profile id must be 1..={PROFILE_ID_MAX_LEN} characters"
        )));
    }
    if matches!(
        trimmed.as_str(),
        "local" | "s3" | "azblob" | "gcs" | "memory"
    ) {
        return Err(CoreError::Validation(format!(
            "'{trimmed}' is reserved for a built-in server storage backend"
        )));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
    {
        return Err(CoreError::Validation(
            "storage profile id must match [a-z0-9-_]+".into(),
        ));
    }
    Ok(trimmed)
}

fn normalize_provider(raw: &str) -> CoreResult<String> {
    let p = raw.trim().to_ascii_lowercase();
    match p.as_str() {
        "r2" | "s3" | "azblob" | "gcs" => Ok(p),
        other => Err(CoreError::Validation(format!(
            "unsupported storage profile provider '{other}' (expected 'r2', 's3', 'azblob', or 'gcs')"
        ))),
    }
}

fn normalize_profile_credentials(
    input: &StorageProfileInput,
    allow_private_endpoints: bool,
) -> CoreResult<RuntimeR2Config> {
    let account_id = input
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
                "account_id may contain only ASCII alphanumeric characters, '-' or '_'".into(),
            ));
        }
    }

    let (endpoint, region) = crate::factory::default_endpoint_and_region(
        input,
        account_id.as_deref(),
        allow_private_endpoints,
    )?;

    let bucket = input.bucket.trim().to_string();
    if bucket.is_empty() {
        return Err(CoreError::Validation("bucket must not be empty".into()));
    }
    let access_key_id = input.access_key_id.trim().to_string();
    let secret_access_key = input.secret_access_key.trim().to_string();
    if access_key_id.is_empty() || secret_access_key.is_empty() {
        return Err(CoreError::Validation(
            "access_key_id and secret_access_key must not be empty".into(),
        ));
    }

    let public_base_url = input
        .public_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|u| {
            let trimmed = u.trim_end_matches('/');
            validate_webhook_target_url(
                "profile.public_base_url",
                trimmed,
                allow_private_endpoints,
            )?;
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
        delete_raw_after_ready: input.delete_raw_after_ready,
    })
}

/// Performs a live Put/Get/Delete round-trip probe against any [`StorageBackend`], returning latency in milliseconds.
pub async fn probe_storage_roundtrip(storage: &dyn StorageBackend) -> CoreResult<u64> {
    let started = Instant::now();
    let probe_key = format!("_stream_probe/{}.txt", new_id());
    let payload = Bytes::from_static(b"stream-storage-connectivity-probe");

    storage.put_bytes(&probe_key, payload.clone()).await?;
    let mut reader = storage.open_read(&probe_key, None).await?;
    let mut fetched = Vec::with_capacity(payload.len());
    while let Some(chunk) = reader.next().await {
        fetched.extend_from_slice(&chunk?);
    }
    let delete_res = storage.delete_prefix(&probe_key).await;
    if let Err(err) = delete_res {
        warn!(key = %probe_key, error = %err, "failed to clean up storage connectivity probe object");
    }
    if fetched != payload.as_ref() {
        return Err(CoreError::Storage(
            "storage connectivity probe payload mismatch after readback".into(),
        ));
    }
    Ok(started.elapsed().as_millis() as u64)
}

fn block_on_storage_future<F, T>(fut: F) -> CoreResult<T>
where
    F: std::future::Future<Output = CoreResult<T>> + Send,
    T: Send,
{
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            return tokio::task::block_in_place(|| handle.block_on(fut));
        }
    }
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|err| {
                        CoreError::External(format!("failed starting resolver runtime: {err}"))
                    })?;
                rt.block_on(fut)
            })
            .join()
            .unwrap_or_else(|_| {
                Err(CoreError::External(
                    "storage profile lazy resolver thread panicked".into(),
                ))
            })
    })
}
