//! Shared application state and request authentication context extraction.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use axum::http::HeaderMap;
use chrono::Utc;
use sha2::{Digest, Sha256};
use stream_core::{
    new_id, AppConfig, AuditEvent, AuthConfig, AuthPolicy, CancellationRegistry, ClusterControlBus,
    CoreError, CoreResult, DiagnosticsLogStore, EdgeUrlSigner, JobDispatcherPort, JobQueue,
    ManifestCache, MediaCapabilities, MetadataStore, MetricsRecorder, ReadyStatusCache,
    StorageBackend, StorageResolver, TenantScope,
};
use stream_http_core::{
    build_playback_signer as shared_build_playback_signer, dynamic_auth as shared_dynamic_auth,
    effective_allow_public_streams as shared_effective_allow_public_streams,
    effective_auth_mode as shared_effective_auth_mode,
    effective_playback_signer as shared_effective_playback_signer,
    resolve_storage_with_sync as shared_resolve_storage_with_sync, spawn_control_bus_listener,
    verify_playback_query_token as shared_verify_playback_query_token, ControlBusSyncDeps,
    HttpMiddlewareState,
};
use stream_playback_api::PlaybackState;
use subtle::ConstantTimeEq;
use tokio_util::sync::CancellationToken;

pub use stream_http_core::{auth_context_from_headers, RuntimePolicyCache};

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
    pub dispatch_bridge: Arc<dyn JobDispatcherPort>,
    pub capabilities: MediaCapabilities,
    pub diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
    pub manifest_cache: Arc<dyn ManifestCache>,
    pub ready_cache: Arc<dyn ReadyStatusCache>,
    pub url_signer: Arc<dyn EdgeUrlSigner>,
    pub rate_limiter: Arc<TokenBucketRateLimiter>,
    pub streams_rate_limiter: Arc<TokenBucketRateLimiter>,
    pub idempotency_locks: IdempotencyLockPool,
    pub playback_signer: Option<PlaybackTokenSigner>,
    pub metrics: Arc<dyn MetricsRecorder>,
    pub shutting_down: Arc<AtomicBool>,
}

impl AppState {
    /// Builds an [`PlaybackTokenSigner`] from [`AuthConfig`] when `playback_signing_secret` is valid.
    pub fn build_playback_signer(auth: &AuthConfig) -> Option<PlaybackTokenSigner> {
        shared_build_playback_signer(auth)
    }

    /// Returns the live [`HotReloadableAuthPolicy`] handle if mounted on `AppState`.
    pub fn dynamic_auth(&self) -> Option<&HotReloadableAuthPolicy> {
        shared_dynamic_auth(&self.auth)
    }

    /// Returns effective `allow_public_streams` flag (dynamic policy overrides static startup config).
    pub fn effective_allow_public_streams(&self) -> bool {
        shared_effective_allow_public_streams(&self.auth, &self.config)
    }

    /// Returns effective [`stream_core::AuthMode`].
    pub fn effective_auth_mode(&self) -> stream_core::AuthMode {
        shared_effective_auth_mode(&self.auth, &self.config)
    }

    /// Returns the effective [`PlaybackTokenSigner`] (dynamic runtime override or static startup).
    pub async fn effective_playback_signer(&self) -> Option<PlaybackTokenSigner> {
        shared_effective_playback_signer(&self.auth, self.playback_signer.as_ref()).await
    }

    /// Verifies a signed playback query token against the active runtime or static signing secret.
    pub async fn verify_playback_query_token(
        &self,
        video_id: &str,
        raw_token: &str,
    ) -> CoreResult<i64> {
        shared_verify_playback_query_token(&self.auth, &self.config, video_id, raw_token).await
    }

    /// Projects this control-plane state into a lean [`PlaybackState`] for composed `--mode all` routing.
    pub fn to_playback_state(&self) -> PlaybackState {
        PlaybackState {
            config: self.config.clone(),
            storage_resolver: Arc::clone(&self.storage_resolver),
            metadata: Arc::clone(&self.metadata),
            auth: Arc::clone(&self.auth),
            control_bus: Arc::clone(&self.control_bus),
            runtime_policy: self.runtime_policy.clone(),
            manifest_cache: Arc::clone(&self.manifest_cache),
            ready_cache: Arc::clone(&self.ready_cache),
            url_signer: Arc::clone(&self.url_signer),
            playback_signer: self.playback_signer.clone(),
            streams_rate_limiter: Arc::clone(&self.streams_rate_limiter),
            metrics: Arc::clone(&self.metrics),
            shutting_down: Arc::clone(&self.shutting_down),
        }
    }

    /// Returns the shared HTTP middleware context for security headers and CORS layers.
    pub fn http_middleware_state(&self) -> HttpMiddlewareState {
        HttpMiddlewareState {
            config: self.config.clone(),
            runtime_policy: self.runtime_policy.clone(),
            storage_resolver: Arc::clone(&self.storage_resolver),
        }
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

/// Returns `true` only for cluster-global admins (`admin` role with `tenant_id == None`).
pub fn is_global_admin(scope: &TenantScope) -> bool {
    scope.is_admin() && scope.tenant_id.is_none()
}

/// Returns `true` only for cluster-global operators/admins (`operator`/`admin` role with `tenant_id == None`).
pub fn is_global_operator(scope: &TenantScope) -> bool {
    scope.is_operator() && scope.tenant_id.is_none()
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
        is_global_admin(scope),
        "cluster-global admin role is required",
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
        is_global_operator(scope),
        "cluster-global operator or admin role is required",
        action_desc,
    )
}

/// Returns `true` when the request carries a valid `[security].admin_bootstrap_token`.
pub fn is_bootstrap_admin_request(state: &AppState, headers: &HeaderMap) -> bool {
    bootstrap_token_matches(state, headers).unwrap_or(false)
}

/// Enforces write/upload RBAC when authentication is enforced.
pub fn require_write_access(
    state: &AppState,
    scope: &TenantScope,
    action_desc: &str,
) -> CoreResult<()> {
    if state.auth.is_enforced() && !scope.can_write() {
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
    let trusted_cidrs: Vec<stream_core::IpCidr> = state
        .config
        .server
        .trusted_proxies
        .iter()
        .filter_map(|raw| raw.trim().parse().ok())
        .collect();
    let source_ip = stream_http_core::extract_client_ip_from_parts(
        headers,
        stream_http_core::current_request_peer_addr(),
        &trusted_cidrs,
    );

    let is_bootstrap = bootstrap_token_matches(state, headers).unwrap_or(false);
    let actor_role = if scope.is_admin() || is_bootstrap {
        "admin".to_string()
    } else if !scope.roles.is_empty() {
        scope.roles.join(",")
    } else {
        "operator".to_string()
    };

    let event = AuditEvent {
        id: new_id(),
        occurred_at: Utc::now(),
        actor_subject: scope
            .subject
            .clone()
            .or_else(|| is_bootstrap.then(|| "bootstrap-admin".to_string()))
            .or_else(|| scope.tenant_id.clone()),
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
    shared_resolve_storage_with_sync(&state.storage_resolver, location, tenant_id).await
}

/// Spawns a background listener reacting to cross-pod [`stream_core::ClusterEvent`] notifications for
/// instant cache invalidation, storage profile reload, and job cancellation propagation.
pub fn spawn_api_control_bus_listener(
    state: &AppState,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    spawn_control_bus_listener(
        ControlBusSyncDeps {
            control_bus: Arc::clone(&state.control_bus),
            ready_cache: Arc::clone(&state.ready_cache),
            manifest_cache: Arc::clone(&state.manifest_cache),
            storage_resolver: Arc::clone(&state.storage_resolver),
            metadata: Arc::clone(&state.metadata),
            runtime_policy: state.runtime_policy.clone(),
            cancellations: Some(Arc::clone(&state.cancellations)),
            auth: Arc::clone(&state.auth),
        },
        shutdown,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use stream_core::{
        AuthMode, AuthPolicyState, CachedManifest, ClusterEvent, InProcessControlBus,
        ManifestCacheKey, ManifestMode, NoopDiagnosticsLogStore, NoopEdgeUrlSigner,
        NoopJobDispatcher, NoopMetricsRecorder, StorageBackendKind,
    };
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
            dispatch_bridge: Arc::new(NoopJobDispatcher),
            capabilities: MediaCapabilities::default(),
            diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
            manifest_cache: Arc::clone(&manifest_cache),
            ready_cache: Arc::new(crate::cache::BoundedReadyStatusCache::default()),
            url_signer: Arc::new(NoopEdgeUrlSigner),
            rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
            streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(
                &cfg.server,
            )),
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

        // ControlBusResynced must invalidate manifest_cache, ready_cache, and reload revoked API keys.
        manifest_cache.put(
            key.clone(),
            CachedManifest {
                body: Arc::from("#EXTM3U\n"),
                etag: "\"e2\"".to_string(),
                content_type: "application/vnd.apple.mpegurl",
                manifest_mode: ManifestMode::Vod,
            },
        );
        state.ready_cache.put(
            "vid-bus-auth",
            Arc::new(stream_core::ReadyVideoSummary {
                tenant_id: None,
                manifest_mode: ManifestMode::Vod,
                has_dash: false,
                storage_location: "local".to_string(),
            }),
        );
        assert!(manifest_cache.get(&key).is_some());
        assert!(state.ready_cache.get("vid-bus-auth").is_some());

        control_bus
            .publish(ClusterEvent::ControlBusResynced)
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            manifest_cache.get(&key).is_none(),
            "ClusterEvent::ControlBusResynced must invalidate manifest_cache"
        );
        assert!(
            state.ready_cache.get("vid-bus-auth").is_none(),
            "ClusterEvent::ControlBusResynced must invalidate ready_cache"
        );

        shutdown.cancel();
        let _ = bus_task.await;
    }
}
