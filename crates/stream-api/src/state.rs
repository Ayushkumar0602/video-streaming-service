//! Shared application state and request authentication context extraction.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use axum::http::{header, HeaderMap};
use chrono::Utc;
use sha2::{Digest, Sha256};
use stream_core::{
    new_id, AppConfig, AuditEvent, AuthConfig, AuthContext, AuthPolicy, ClusterControlBus,
    ClusterEvent, CoreError, CoreResult, DiagnosticsLogStore, EdgeUrlSigner, JobQueue,
    ManifestCache, MetadataStore, MetricsRecorder, ReadyStatusCache, RuntimePolicySnapshot,
    StorageBackend, StorageResolver, TenantScope,
};
use stream_media::MediaCapabilities;
use stream_worker::{CancellationRegistry, ComputeDispatchBridge};
use subtle::ConstantTimeEq;
use tokio_util::sync::CancellationToken;

use crate::auth::{HotReloadableAuthPolicy, PlaybackTokenSigner};
use crate::rate_limit::TokenBucketRateLimiter;

const IDEMPOTENCY_LOCK_SHARDS: usize = 128;

/// Fixed-memory striped async mutex pool serializing concurrent requests with identical idempotency keys.
#[derive(Clone, Debug)]
pub struct IdempotencyLockPool {
    shards: Arc<Vec<tokio::sync::Mutex<()>>>,
}

impl Default for IdempotencyLockPool {
    fn default() -> Self {
        let mut shards = Vec::with_capacity(IDEMPOTENCY_LOCK_SHARDS);
        for _ in 0..IDEMPOTENCY_LOCK_SHARDS {
            shards.push(tokio::sync::Mutex::new(()));
        }
        Self {
            shards: Arc::new(shards),
        }
    }
}

impl IdempotencyLockPool {
    /// Acquires the shard lock corresponding to `(tenant_scope, idempotency_key)`.
    pub async fn lock(&self, tenant_scope: &str, key: &str) -> tokio::sync::MutexGuard<'_, ()> {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in tenant_scope.as_bytes() {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        hash ^= 0xff;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
        for &b in key.as_bytes() {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        let idx = (hash as usize) % self.shards.len();
        self.shards[idx].lock().await
    }
}

/// Live in-memory cache of the active [`RuntimePolicySnapshot`] synchronized across pods.
#[derive(Clone, Debug)]
pub struct RuntimePolicyCache {
    inner: Arc<tokio::sync::RwLock<RuntimePolicySnapshot>>,
}

impl Default for RuntimePolicyCache {
    fn default() -> Self {
        Self::new(RuntimePolicySnapshot::default())
    }
}

impl RuntimePolicyCache {
    /// Creates a cache seeded with `snapshot`.
    pub fn new(snapshot: RuntimePolicySnapshot) -> Self {
        Self {
            inner: Arc::new(tokio::sync::RwLock::new(snapshot)),
        }
    }

    /// Creates a cache seeded from static startup [`AppConfig`].
    pub fn from_config(cfg: &AppConfig) -> Self {
        Self::new(RuntimePolicySnapshot::from_config(cfg))
    }

    /// Returns a cloned snapshot of the currently cached runtime policy.
    pub async fn get(&self) -> RuntimePolicySnapshot {
        self.inner.read().await.clone()
    }

    /// Replaces the cached runtime policy snapshot atomically.
    pub async fn set(&self, snapshot: RuntimePolicySnapshot) {
        *self.inner.write().await = snapshot;
    }

    /// Refreshes the cached snapshot from `metadata` when a persisted row exists.
    pub async fn sync_from_store(&self, metadata: &dyn MetadataStore) -> CoreResult<()> {
        let _ = self.sync_from_store_changed(metadata).await?;
        Ok(())
    }

    /// Refreshes the cached snapshot from `metadata`, returning `true` if the snapshot changed.
    pub async fn sync_from_store_changed(&self, metadata: &dyn MetadataStore) -> CoreResult<bool> {
        if let Some(snapshot) = metadata.get_runtime_policy().await? {
            let mut guard = self.inner.write().await;
            if *guard != snapshot {
                *guard = snapshot;
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Shared dependencies injected into Axum HTTP API and stream delivery handlers.
#[derive(Clone)]
pub struct AppState {
    pub config: AppConfig,
    pub storage: Arc<dyn StorageBackend>,
    pub storage_resolver: Arc<dyn StorageResolver>,
    pub metadata: Arc<dyn MetadataStore>,
    pub queue: Arc<dyn JobQueue>,
    pub auth: Arc<dyn AuthPolicy>,
    pub cancellations: Arc<CancellationRegistry>,
    pub control_bus: Arc<dyn ClusterControlBus>,
    pub runtime_policy: RuntimePolicyCache,
    pub dispatch_bridge: Arc<ComputeDispatchBridge>,
    pub capabilities: MediaCapabilities,
    pub diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
    pub manifest_cache: Arc<dyn ManifestCache>,
    pub ready_cache: Arc<dyn ReadyStatusCache>,
    pub url_signer: Arc<dyn EdgeUrlSigner>,
    pub rate_limiter: Arc<TokenBucketRateLimiter>,
    pub idempotency_locks: IdempotencyLockPool,
    pub playback_signer: Option<PlaybackTokenSigner>,
    pub metrics: Arc<dyn MetricsRecorder>,
    pub shutting_down: Arc<AtomicBool>,
}

impl AppState {
    /// Builds an [`PlaybackTokenSigner`] from [`AuthConfig`] when `playback_signing_secret` is valid.
    pub fn build_playback_signer(auth: &AuthConfig) -> Option<PlaybackTokenSigner> {
        auth.playback_signing_secret
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|secret| PlaybackTokenSigner::new(secret, auth.playback_token_ttl_secs).ok())
    }

    /// Returns the live [`HotReloadableAuthPolicy`] handle if mounted on `AppState`.
    pub fn dynamic_auth(&self) -> Option<&HotReloadableAuthPolicy> {
        self.auth
            .as_any()
            .and_then(|any| any.downcast_ref::<HotReloadableAuthPolicy>())
    }

    /// Returns effective `allow_public_streams` flag (dynamic policy overrides static startup config).
    pub fn effective_allow_public_streams(&self) -> bool {
        self.dynamic_auth()
            .map(HotReloadableAuthPolicy::allow_public_streams)
            .unwrap_or(self.config.auth.allow_public_streams)
    }

    /// Returns effective [`stream_core::AuthMode`].
    pub fn effective_auth_mode(&self) -> stream_core::AuthMode {
        self.dynamic_auth()
            .map(HotReloadableAuthPolicy::effective_mode)
            .unwrap_or(self.config.auth.mode)
    }

    /// Returns the effective [`PlaybackTokenSigner`] (dynamic runtime override or static startup).
    pub async fn effective_playback_signer(&self) -> Option<PlaybackTokenSigner> {
        if let Some(dyn_auth) = self.dynamic_auth() {
            return dyn_auth.snapshot().await.playback_signer.clone();
        }
        self.playback_signer.clone()
    }

    /// Verifies a signed playback query token against the active runtime or static signing secret.
    pub async fn verify_playback_query_token(
        &self,
        video_id: &str,
        raw_token: &str,
    ) -> CoreResult<i64> {
        if let Some(dyn_auth) = self.dynamic_auth() {
            let snap = dyn_auth.snapshot().await;
            let Some(secret) = snap
                .playback_signing_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Err(CoreError::Unauthorized(
                    "playback token authentication is not configured".into(),
                ));
            };
            return crate::auth::verify_playback_token_with_exp(secret, video_id, raw_token);
        }
        let Some(secret) = self
            .config
            .auth
            .playback_signing_secret
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(CoreError::Unauthorized(
                "playback token authentication is not configured".into(),
            ));
        };
        crate::auth::verify_playback_token_with_exp(secret, video_id, raw_token)
    }
}

/// Resolves the caller's [`TenantScope`], reusing any scope cached by `rate_limit_middleware`
/// so `state.auth.authorize` is never invoked twice per HTTP request.
pub async fn authorize_request(
    state: &AppState,
    headers: &HeaderMap,
    cached_scope: Option<&TenantScope>,
) -> CoreResult<TenantScope> {
    if let Some(scope) = cached_scope {
        return Ok(scope.clone());
    }
    state
        .auth
        .authorize(auth_context_from_headers(headers))
        .await
}

/// Authorizes an admin control-plane request, honoring `[security].admin_bootstrap_token`
/// BEFORE delegating to [`authorize_request`] so `:9090` operator access never locks out under
/// `api_key`, `jwt`, or `oidc` authentication modes.
pub async fn authorize_admin_or_request(
    state: &AppState,
    headers: &HeaderMap,
    cached_scope: Option<&TenantScope>,
) -> CoreResult<TenantScope> {
    if is_bootstrap_admin_request(state, headers) {
        return Ok(TenantScope {
            tenant_id: None,
            subject: Some("bootstrap-admin".to_string()),
            roles: vec!["admin".to_string()],
        });
    }
    authorize_request(state, headers, cached_scope).await
}

/// Extracts caller authentication credentials and tenant hints from HTTP headers.
pub fn auth_context_from_headers(headers: &HeaderMap) -> AuthContext {
    let bearer_token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            let trimmed = raw.trim();
            trimmed
                .get(..7)
                .filter(|prefix| prefix.eq_ignore_ascii_case("bearer "))
                .map(|_| trimmed[7..].trim().to_string())
        })
        .filter(|token| !token.is_empty());

    let api_key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    let tenant_hint = headers
        .get("x-tenant-id")
        .or_else(|| headers.get("x-tenant-hint"))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    AuthContext {
        bearer_token,
        api_key,
        tenant_hint,
    }
}

fn require_role_or_bootstrap(
    state: &AppState,
    headers: &HeaderMap,
    has_role: bool,
    required_role_msg: &str,
    action_desc: &str,
) -> CoreResult<()> {
    if bootstrap_token_matches(state, headers)? {
        return Ok(());
    }
    if state.auth.is_enforced() {
        if has_role {
            return Ok(());
        }
        return Err(CoreError::Forbidden(format!(
            "{required_role_msg} to {action_desc}"
        )));
    }
    if state.config.security.protect_admin_routes
        && state
            .config
            .security
            .admin_bootstrap_token
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    {
        return Err(CoreError::Unauthorized(format!(
            "admin token is required to {action_desc}"
        )));
    }
    Ok(())
}

/// Validates admin privileges against either [`AuthPolicy`] or `[security].admin_bootstrap_token`.
pub fn require_admin_access(
    state: &AppState,
    headers: &HeaderMap,
    scope: &TenantScope,
    action_desc: &str,
) -> CoreResult<()> {
    require_role_or_bootstrap(
        state,
        headers,
        scope.is_admin(),
        "admin role is required",
        action_desc,
    )
}

/// Validates operator-or-admin privileges for monitoring and job intervention actions.
pub fn require_operator_access(
    state: &AppState,
    headers: &HeaderMap,
    scope: &TenantScope,
    action_desc: &str,
) -> CoreResult<()> {
    require_role_or_bootstrap(
        state,
        headers,
        scope.is_operator(),
        "operator or admin role is required",
        action_desc,
    )
}

/// Returns `true` when the request carries a valid `[security].admin_bootstrap_token`.
pub fn is_bootstrap_admin_request(state: &AppState, headers: &HeaderMap) -> bool {
    bootstrap_token_matches(state, headers).unwrap_or(false)
}

/// Enforces write/upload RBAC when authentication is enforced and explicit roles are attached.
pub fn require_write_access(
    state: &AppState,
    scope: &TenantScope,
    action_desc: &str,
) -> CoreResult<()> {
    if state.auth.is_enforced() && !scope.roles.is_empty() && !scope.can_write() {
        return Err(CoreError::Forbidden(format!(
            "write role (admin, operator, uploader) is required to {action_desc}"
        )));
    }
    Ok(())
}

fn bootstrap_token_matches(state: &AppState, headers: &HeaderMap) -> CoreResult<bool> {
    let Some(expected) = state
        .config
        .security
        .admin_bootstrap_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(false);
    };

    let provided = headers
        .get("x-admin-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| auth_context_from_headers(headers).bearer_token);

    let Some(candidate) = provided else {
        return Ok(false);
    };
    let expected_digest = Sha256::digest(expected.as_bytes());
    let candidate_digest = Sha256::digest(candidate.as_bytes());
    if bool::from(expected_digest.ct_eq(&candidate_digest)) {
        return Ok(true);
    }
    if !state.auth.is_enforced() {
        return Err(CoreError::Forbidden("invalid admin bootstrap token".into()));
    }
    Ok(false)
}

/// Structured metadata for recording an immutable control-plane audit event.
pub struct AuditRecordInput<'a> {
    pub action: &'a str,
    pub target_type: &'a str,
    pub target_id: Option<&'a str>,
    pub outcome: &'a str,
    pub metadata: serde_json::Value,
}

/// Best-effort immutable audit recording helper that strips credentials before persisting.
pub async fn record_control_audit_event(
    state: &AppState,
    headers: &HeaderMap,
    scope: &TenantScope,
    input: AuditRecordInput<'_>,
) {
    let source_ip = headers
        .get("x-forwarded-for")
        .or_else(|| headers.get("x-real-ip"))
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let actor_role = if scope.is_admin() || bootstrap_token_matches(state, headers).unwrap_or(false)
    {
        "admin".to_string()
    } else if !scope.roles.is_empty() {
        scope.roles.join(",")
    } else {
        "operator".to_string()
    };

    let event = AuditEvent {
        id: new_id(),
        occurred_at: Utc::now(),
        actor_subject: scope.tenant_id.clone(),
        actor_role,
        tenant_id: scope.tenant_id.clone(),
        action: input.action.to_string(),
        target_type: input.target_type.to_string(),
        target_id: input.target_id.map(ToOwned::to_owned),
        outcome: input.outcome.to_string(),
        source_ip,
        metadata_json: Some(input.metadata.to_string()),
    };

    if let Err(err) = state.metadata.record_audit_event(&event).await {
        tracing::warn!(error = %err, action = input.action, "failed to persist security audit event");
    }
}

/// Resolves a storage backend for `location`, triggering an immediate DB resync on cache miss
/// while immediately failing closed on cross-tenant ownership violations (`403 Forbidden`).
pub async fn resolve_storage_with_sync(
    state: &AppState,
    location: &str,
    tenant_id: Option<&str>,
) -> CoreResult<Arc<dyn StorageBackend>> {
    match state
        .storage_resolver
        .resolve_for_tenant(location, tenant_id)
    {
        Ok(storage) => Ok(storage),
        Err(err @ CoreError::Forbidden(_)) => Err(err),
        Err(_) => {
            let _ = state.storage_resolver.sync_from_store().await;
            state
                .storage_resolver
                .resolve_for_tenant(location, tenant_id)
        }
    }
}

/// Spawns a background listener reacting to cross-pod [`ClusterEvent`] notifications for
/// instant cache invalidation, storage profile reload, and job cancellation propagation.
pub fn spawn_api_control_bus_listener(
    state: &AppState,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let mut rx = state.control_bus.subscribe();
    let ready_cache = Arc::clone(&state.ready_cache);
    let manifest_cache = Arc::clone(&state.manifest_cache);
    let storage_resolver = Arc::clone(&state.storage_resolver);
    let metadata = Arc::clone(&state.metadata);
    let runtime_policy = state.runtime_policy.clone();
    let cancellations = Arc::clone(&state.cancellations);
    let auth = Arc::clone(&state.auth);

    tokio::spawn(async move {
        let fallback_period = std::time::Duration::from_secs(60);
        let mut fallback_tick = tokio::time::interval_at(
            tokio::time::Instant::now() + fallback_period,
            fallback_period,
        );
        fallback_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = fallback_tick.tick() => {
                    let _ = storage_resolver.sync_from_store().await;
                    if let Ok(true) = runtime_policy.sync_from_store_changed(&*metadata).await {
                        manifest_cache.invalidate_all();
                    }
                    if let Some(dyn_auth) = auth
                        .as_any()
                        .and_then(|a| a.downcast_ref::<HotReloadableAuthPolicy>())
                    {
                        if let Ok(true) = dyn_auth.sync_from_store_changed().await {
                            manifest_cache.invalidate_all();
                        }
                    }
                }
                res = rx.recv() => match res {
                    Ok(ClusterEvent::StorageProfileChanged { .. }) => {
                        let _ = storage_resolver.sync_from_store().await;
                        manifest_cache.invalidate_all();
                    }
                    Ok(ClusterEvent::RuntimePolicyChanged { .. }) => {
                        let _ = runtime_policy.sync_from_store(&*metadata).await;
                        manifest_cache.invalidate_all();
                    }
                    Ok(ClusterEvent::AuthPolicyChanged { .. }) => {
                        if let Some(dyn_auth) = auth
                            .as_any()
                            .and_then(|a| a.downcast_ref::<HotReloadableAuthPolicy>())
                        {
                            let _ = dyn_auth.sync_from_store().await;
                        }
                        manifest_cache.invalidate_all();
                    }
                    Ok(ClusterEvent::ApiKeyRevoked { key_id }) => {
                        if let Some(dyn_auth) = auth
                            .as_any()
                            .and_then(|a| a.downcast_ref::<HotReloadableAuthPolicy>())
                        {
                            dyn_auth.evict_api_key(&key_id).await;
                        }
                    }
                    Ok(ClusterEvent::VideoInvalidated { video_id }) => {
                        ready_cache.invalidate(&video_id);
                        manifest_cache.invalidate_video(&video_id);
                    }
                    Ok(ClusterEvent::VideoCancelled { video_id }) => {
                        cancellations.cancel(&video_id);
                        ready_cache.invalidate(&video_id);
                        manifest_cache.invalidate_video(&video_id);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let _ = storage_resolver.sync_from_store().await;
                        let _ = runtime_policy.sync_from_store(&*metadata).await;
                        manifest_cache.invalidate_all();
                        if let Some(dyn_auth) = auth
                            .as_any()
                            .and_then(|a| a.downcast_ref::<HotReloadableAuthPolicy>())
                        {
                            let _ = dyn_auth.sync_from_store().await;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use stream_core::{
        AuthMode, AuthPolicyState, CachedManifest, InProcessControlBus, ManifestCacheKey,
        ManifestMode, NoopDiagnosticsLogStore, NoopEdgeUrlSigner, NoopMetricsRecorder,
        StorageBackendKind,
    };
    use stream_media::MediaCapabilities;
    use stream_metadata::SqliteMetadataStore;
    use stream_queue::SqliteJobQueue;
    use stream_storage::{NoopDevCipher, OpenDalStorage, RuntimeStorageResolver};
    use tempfile::TempDir;

    #[tokio::test]
    async fn control_bus_auth_policy_changed_and_sync_from_store_changed_invalidate_manifest_cache()
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state-bus.db");
        let metadata_store = SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            db_path.display()
        ))
        .await
        .unwrap();
        let queue = Arc::new(SqliteJobQueue::new(metadata_store.pool().clone()));
        let metadata: Arc<dyn MetadataStore> = Arc::new(metadata_store);

        let mut cfg = AppConfig::default();
        cfg.storage.backend = StorageBackendKind::Local;
        cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
        cfg.auth.mode = AuthMode::ApiKey;
        cfg.auth.allow_public_streams = true;

        let primary: Arc<dyn StorageBackend> =
            Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
        let resolver: Arc<dyn StorageResolver> = Arc::new(
            RuntimeStorageResolver::with_options(
                cfg.storage.backend,
                Arc::clone(&primary),
                Some(dir.path().join("r2-runtime.json")),
                true,
            )
            .await,
        );
        let cipher: Arc<dyn stream_core::SecretCipher> = Arc::new(NoopDevCipher);
        let hot_auth = Arc::new(
            HotReloadableAuthPolicy::new(cfg.auth.clone(), Arc::clone(&metadata), cipher)
                .await
                .unwrap(),
        );
        let manifest_cache: Arc<dyn ManifestCache> =
            Arc::new(crate::cache::BoundedManifestCache::default());
        let control_bus: Arc<dyn ClusterControlBus> = Arc::new(InProcessControlBus::default());

        let state = AppState {
            config: cfg.clone(),
            storage: primary,
            storage_resolver: resolver,
            metadata: Arc::clone(&metadata),
            queue,
            auth: Arc::clone(&hot_auth) as Arc<dyn AuthPolicy>,
            cancellations: Arc::new(CancellationRegistry::new()),
            control_bus: Arc::clone(&control_bus),
            runtime_policy: RuntimePolicyCache::default(),
            dispatch_bridge: Arc::new(ComputeDispatchBridge::default()),
            capabilities: MediaCapabilities::default(),
            diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
            manifest_cache: Arc::clone(&manifest_cache),
            ready_cache: Arc::new(crate::cache::BoundedReadyStatusCache::default()),
            url_signer: Arc::new(NoopEdgeUrlSigner),
            rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
            idempotency_locks: IdempotencyLockPool::default(),
            playback_signer: None,
            metrics: Arc::new(NoopMetricsRecorder),
            shutting_down: Arc::new(AtomicBool::new(false)),
        };

        assert!(!hot_auth.sync_from_store_changed().await.unwrap());

        let key = ManifestCacheKey {
            video_id: "vid-bus-auth".to_string(),
            artifact_path: "master.m3u8".to_string(),
            variant_key: String::new(),
        };
        manifest_cache.put(
            key.clone(),
            CachedManifest {
                body: Arc::from("#EXTM3U\n"),
                etag: "\"e1\"".to_string(),
                content_type: "application/vnd.apple.mpegurl",
                manifest_mode: ManifestMode::Vod,
            },
        );
        assert!(manifest_cache.get(&key).is_some());

        let shutdown = CancellationToken::new();
        let bus_task = spawn_api_control_bus_listener(&state, shutdown.clone());

        metadata
            .upsert_auth_policy_state(&AuthPolicyState {
                version: 1,
                mode: "api_key".to_string(),
                allow_public_streams: false,
                playback_token_ttl_secs: 300,
                jwt_issuer: None,
                jwt_audience: None,
                oidc_jwks_uri: None,
                oidc_tenant_claim: None,
                encrypted_secrets_json: None,
                updated_at: Utc::now(),
            })
            .await
            .unwrap();

        control_bus
            .publish(ClusterEvent::AuthPolicyChanged { version: 1 })
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert!(!state.effective_allow_public_streams());
        assert!(
            manifest_cache.get(&key).is_none(),
            "ClusterEvent::AuthPolicyChanged must invalidate manifest_cache"
        );

        // Also verify sync_from_store_changed detects out-of-band DB mutations (fallback tick path).
        metadata
            .upsert_auth_policy_state(&AuthPolicyState {
                version: 2,
                mode: "api_key".to_string(),
                allow_public_streams: true,
                playback_token_ttl_secs: 300,
                jwt_issuer: None,
                jwt_audience: None,
                oidc_jwks_uri: None,
                oidc_tenant_claim: None,
                encrypted_secrets_json: None,
                updated_at: Utc::now(),
            })
            .await
            .unwrap();
        assert!(hot_auth.sync_from_store_changed().await.unwrap());
        assert!(!hot_auth.sync_from_store_changed().await.unwrap());

        shutdown.cancel();
        let _ = bus_task.await;
    }
}
