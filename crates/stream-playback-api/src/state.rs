//! Lean playback-plane state and cross-pod control bus synchronization.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use stream_core::{
    AppConfig, AuthConfig, AuthMode, AuthPolicy, ClusterControlBus, CoreResult, EdgeUrlSigner,
    ManifestCache, MetadataStore, MetricsRecorder, ReadyStatusCache, StorageResolver,
};
use stream_http_core::{
    build_playback_signer as shared_build_playback_signer, dynamic_auth as shared_dynamic_auth,
    effective_allow_public_streams as shared_effective_allow_public_streams,
    effective_auth_mode as shared_effective_auth_mode,
    effective_playback_signer as shared_effective_playback_signer,
    spawn_control_bus_listener, verify_playback_query_token as shared_verify_playback_query_token,
    ControlBusSyncDeps, HotReloadableAuthPolicy, HttpMiddlewareState, PlaybackTokenSigner,
    RuntimePolicyCache, TokenBucketRateLimiter,
};
use tokio_util::sync::CancellationToken;

/// Dependencies injected into lean playback HTTP handlers (`/streams/*`, `/watch/{id}`,
/// `/v1/videos/{id}/abr-config`, and read-only health/readiness/metrics probes).
#[derive(Clone)]
pub struct PlaybackState {
    pub config: AppConfig,
    pub storage_resolver: Arc<dyn StorageResolver>,
    pub metadata: Arc<dyn MetadataStore>,
    pub auth: Arc<dyn AuthPolicy>,
    pub control_bus: Arc<dyn ClusterControlBus>,
    pub runtime_policy: RuntimePolicyCache,
    pub manifest_cache: Arc<dyn ManifestCache>,
    pub ready_cache: Arc<dyn ReadyStatusCache>,
    pub url_signer: Arc<dyn EdgeUrlSigner>,
    pub playback_signer: Option<PlaybackTokenSigner>,
    pub streams_rate_limiter: Arc<TokenBucketRateLimiter>,
    pub metrics: Arc<dyn MetricsRecorder>,
    pub shutting_down: Arc<AtomicBool>,
}

impl PlaybackState {
    /// Builds a [`PlaybackTokenSigner`] from [`AuthConfig`] when `playback_signing_secret` is valid.
    pub fn build_playback_signer(auth: &AuthConfig) -> Option<PlaybackTokenSigner> {
        shared_build_playback_signer(auth)
    }

    /// Returns the live [`HotReloadableAuthPolicy`] handle if mounted on `PlaybackState`.
    pub fn dynamic_auth(&self) -> Option<&HotReloadableAuthPolicy> {
        shared_dynamic_auth(&self.auth)
    }

    /// Returns effective `allow_public_streams` flag (dynamic policy overrides static startup config).
    pub fn effective_allow_public_streams(&self) -> bool {
        shared_effective_allow_public_streams(&self.auth, &self.config)
    }

    /// Returns effective [`AuthMode`].
    pub fn effective_auth_mode(&self) -> AuthMode {
        shared_effective_auth_mode(&self.auth, &self.config)
    }

    /// Returns the effective [`PlaybackTokenSigner`] (dynamic runtime override or static startup).
    pub async fn effective_playback_signer(&self) -> Option<PlaybackTokenSigner> {
        shared_effective_playback_signer(&self.auth, self.playback_signer.as_ref()).await
    }

    /// Verifies a signed playback query/header/cookie token against the active runtime or static secret.
    pub async fn verify_playback_query_token(
        &self,
        video_id: &str,
        raw_token: &str,
    ) -> CoreResult<i64> {
        shared_verify_playback_query_token(&self.auth, &self.config, video_id, raw_token).await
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

/// Spawns a background listener reacting to cross-pod [`stream_core::ClusterEvent`]
/// notifications (`LISTEN stream_control_events`) to invalidate `ready_cache`, `manifest_cache`,
/// `storage_resolver`, `runtime_policy`, and `auth`.
pub fn spawn_playback_control_bus_listener(
    state: &PlaybackState,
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
            cancellations: None,
            auth: Arc::clone(&state.auth),
        },
        shutdown,
    )
}
