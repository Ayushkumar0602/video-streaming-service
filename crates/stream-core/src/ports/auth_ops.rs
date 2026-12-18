//! Authentication, tenant scoping, caching, diagnostics, cluster sync, edge signing, metrics, and webhook ports.

use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_core::Stream;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncRead;

use crate::{CoreError, CoreResult, ManifestMode, VideoStatus};

/// Exclusive lease guard protecting periodic distributed maintenance sweeps.
#[async_trait]
pub trait MaintenanceLockGuard: Send + Sync {
    async fn release(self: Box<Self>);
}

/// Object-safe boxed asynchronous reader used for streaming uploads into storage backends.
pub type BoxAsyncRead = Box<dyn AsyncRead + Send + Unpin>;

/// Object-safe boxed stream of byte chunks returned when reading objects from storage.
pub type ByteStream = Pin<Box<dyn Stream<Item = CoreResult<Bytes>> + Send>>;

/// Thread-safe progress callback reporting integer completion percentage (`0..=100`).
pub type ProgressSink = Arc<dyn Fn(u8) + Send + Sync>;

/// Lifecycle notification payload delivered by [`WebhookNotifier`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookEvent {
    pub event_type: String,
    pub video_id: String,
    pub status: VideoStatus,
    pub error_message: Option<String>,
    pub override_url: Option<String>,
    pub timestamp: DateTime<Utc>,
}

impl WebhookEvent {
    /// Creates a `video.ready` event for a video that finished packaging.
    pub fn ready(video_id: impl Into<String>, override_url: Option<String>) -> Self {
        Self {
            event_type: "video.ready".to_string(),
            video_id: video_id.into(),
            status: VideoStatus::Ready,
            error_message: None,
            override_url,
            timestamp: Utc::now(),
        }
    }

    /// Creates a `video.failed` event describing why processing failed.
    pub fn failed(
        video_id: impl Into<String>,
        error: impl Into<String>,
        override_url: Option<String>,
    ) -> Self {
        Self {
            event_type: "video.failed".to_string(),
            video_id: video_id.into(),
            status: VideoStatus::Failed,
            error_message: Some(error.into()),
            override_url,
            timestamp: Utc::now(),
        }
    }
}

/// Request authentication context passed to [`AuthPolicy::authorize`].
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthContext {
    pub bearer_token: Option<String>,
    pub api_key: Option<String>,
    pub tenant_hint: Option<String>,
}

impl std::fmt::Debug for AuthContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthContext")
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[redacted]"),
            )
            .field("api_key", &self.api_key.as_ref().map(|_| "[redacted]"))
            .field("tenant_hint", &self.tenant_hint)
            .finish()
    }
}

/// Resolved caller/tenant identity returned by [`AuthPolicy::authorize`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantScope {
    pub tenant_id: Option<String>,
    pub subject: Option<String>,
    pub roles: Vec<String>,
}

impl TenantScope {
    /// Returns `true` if any assigned role matches `allowed` (case-insensitive).
    pub fn has_any_role(&self, allowed: &[&str]) -> bool {
        self.roles.iter().any(|role| {
            allowed
                .iter()
                .any(|target| role.eq_ignore_ascii_case(target))
        })
    }

    /// Returns `true` when the caller holds the `"admin"` role (case-insensitive).
    pub fn is_admin(&self) -> bool {
        self.has_any_role(&["admin"])
    }

    /// Returns `true` when the caller holds `"admin"` without being scoped to a single tenant.
    pub fn is_global_admin(&self) -> bool {
        self.is_admin() && self.tenant_id.is_none()
    }

    /// Returns `true` when the caller holds `"admin"` or `"operator"`.
    pub fn is_operator(&self) -> bool {
        self.has_any_role(&["admin", "operator"])
    }

    /// Returns `true` when the caller can upload/mutate media in their tenant scope.
    pub fn can_write(&self) -> bool {
        self.has_any_role(&["admin", "operator", "uploader", "writer", "editor"])
    }
}

/// Verifies that `scope` is authorized to access a resource owned by `resource_tenant`.
///
/// Returns [`CoreError::NotFound`] on cross-tenant mismatch to prevent UUID enumeration.
pub fn authorize_tenant_access(
    scope: &TenantScope,
    resource_tenant: Option<&str>,
    resource_label: &str,
) -> CoreResult<()> {
    if scope.is_global_admin() {
        return Ok(());
    }
    if let Some(caller_tenant) = scope.tenant_id.as_deref() {
        if resource_tenant == Some(caller_tenant) {
            return Ok(());
        }
    }
    Err(CoreError::NotFound(resource_label.to_string()))
}

/// Enforces tenant ownership when authentication is enforced or when a caller carries a tenant ID.
pub fn enforce_tenant_isolation(
    auth_enforced: bool,
    scope: &TenantScope,
    resource_tenant: Option<&str>,
    resource_label: &str,
) -> CoreResult<()> {
    if !auth_enforced && scope.tenant_id.is_none() {
        return Ok(());
    }
    authorize_tenant_access(scope, resource_tenant, resource_label)
}

/// Port for request authentication and tenant scoping.
#[async_trait]
pub trait AuthPolicy: Send + Sync {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope>;

    /// Returns `true` if this policy enforces authentication/tenant/role checks.
    ///
    /// Returns `false` only for [`AllowAllAuthPolicy`] so custom injected policies cannot be
    /// bypassed when `config.auth.mode == AuthMode::Disabled`.
    fn is_enforced(&self) -> bool {
        true
    }
    /// Returns an optional `Any` handle for concrete policy downcasting (ISP).
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }
}

/// Default permissive [`AuthPolicy`] allowing unauthenticated single-tenant MVP access.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllowAllAuthPolicy;

#[async_trait]
impl AuthPolicy for AllowAllAuthPolicy {
    async fn authorize(&self, _ctx: AuthContext) -> CoreResult<TenantScope> {
        Ok(TenantScope::default())
    }

    fn is_enforced(&self) -> bool {
        false
    }
}

/// Port for delivering asynchronous video lifecycle webhook events.
#[async_trait]
pub trait WebhookNotifier: Send + Sync {
    async fn notify(&self, event: WebhookEvent) -> CoreResult<()>;

    /// Performs a single non-retrying delivery attempt; used by `OutboxDispatcher`.
    async fn deliver_once(&self, event: WebhookEvent) -> CoreResult<()> {
        self.notify(event).await
    }
}

/// No-op [`WebhookNotifier`] used when webhook delivery is disabled.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWebhookNotifier;

#[async_trait]
impl WebhookNotifier for NoopWebhookNotifier {
    async fn notify(&self, _event: WebhookEvent) -> CoreResult<()> {
        Ok(())
    }
}

/// Single captured diagnostic log event stored for `/v1/admin/logs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticLogEntry {
    pub timestamp: DateTime<Utc>,
    pub level: String,
    pub target: String,
    pub message: String,
}

/// Port for bounded in-memory log retrieval exposed to control-plane admins.
pub trait DiagnosticsLogStore: Send + Sync {
    fn push(&self, entry: DiagnosticLogEntry);
    fn recent(&self, limit: usize) -> Vec<DiagnosticLogEntry>;
}

/// No-op [`DiagnosticsLogStore`] used when in-memory log capture is disabled.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopDiagnosticsLogStore;

impl DiagnosticsLogStore for NoopDiagnosticsLogStore {
    fn push(&self, _entry: DiagnosticLogEntry) {}

    fn recent(&self, _limit: usize) -> Vec<DiagnosticLogEntry> {
        Vec::new()
    }
}

/// Composite cache key identifying a packaged manifest variant for a video.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ManifestCacheKey {
    pub video_id: String,
    pub artifact_path: String,
    pub variant_key: String,
}

/// Cached manifest response payload with precomputed ETag and metadata.
#[derive(Debug, Clone)]
pub struct CachedManifest {
    pub body: Arc<str>,
    pub etag: String,
    pub content_type: &'static str,
    pub manifest_mode: ManifestMode,
}

/// Port for caching rendered manifest payloads in memory or external stores.
pub trait ManifestCache: Send + Sync {
    fn get(&self, key: &ManifestCacheKey) -> Option<CachedManifest>;
    fn put(&self, key: ManifestCacheKey, value: CachedManifest);
    /// Returns the current invalidation generation for `video_id`.
    ///
    /// Callers filling the cache after an async read should snapshot this generation beforehand
    /// and write via [`Self::put_if_unchanged`] so concurrent invalidations are never overwritten.
    fn generation(&self, _video_id: &str) -> u64 {
        0
    }
    /// Stores `value` only if `video_id`'s invalidation generation still equals `expected_generation`.
    fn put_if_unchanged(
        &self,
        key: ManifestCacheKey,
        value: CachedManifest,
        expected_generation: u64,
    ) {
        if self.generation(&key.video_id) == expected_generation {
            self.put(key, value);
        }
    }
    fn invalidate_video(&self, video_id: &str);
    /// Clears all cached manifests and bumps the global epoch to prevent stale concurrent fills.
    fn invalidate_all(&self) {}
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }
}

/// No-op [`ManifestCache`] used when manifest caching is disabled or in unit tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopManifestCache;

impl ManifestCache for NoopManifestCache {
    fn get(&self, _key: &ManifestCacheKey) -> Option<CachedManifest> {
        None
    }

    fn put(&self, _key: ManifestCacheKey, _value: CachedManifest) {}

    fn invalidate_video(&self, _video_id: &str) {}
}

/// Lightweight metadata summary cached for ready VOD videos on the hot playback path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadyVideoSummary {
    pub tenant_id: Option<String>,
    pub manifest_mode: ManifestMode,
    pub has_dash: bool,
    pub storage_location: String,
}

/// Port for caching ready VOD video status summaries to eliminate per-segment DB lookups.
pub trait ReadyStatusCache: Send + Sync {
    fn get(&self, video_id: &str) -> Option<Arc<ReadyVideoSummary>>;
    fn put(&self, video_id: &str, summary: Arc<ReadyVideoSummary>);
    /// Returns the current invalidation generation for `video_id`.
    ///
    /// Callers filling the cache after an async DB lookup should snapshot this generation beforehand
    /// and write via [`Self::put_if_unchanged`] so concurrent invalidations cannot be resurrected.
    fn generation(&self, _video_id: &str) -> u64 {
        0
    }
    /// Stores `summary` only if `video_id`'s invalidation generation still equals `expected_generation`.
    fn put_if_unchanged(
        &self,
        video_id: &str,
        summary: Arc<ReadyVideoSummary>,
        expected_generation: u64,
    ) {
        if self.generation(video_id) == expected_generation {
            self.put(video_id, summary);
        }
    }
    fn invalidate(&self, video_id: &str);
    fn invalidate_all(&self) {}
}

/// No-op [`ReadyStatusCache`] used when ready-status caching is disabled or in unit tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopReadyStatusCache;

impl ReadyStatusCache for NoopReadyStatusCache {
    fn get(&self, _video_id: &str) -> Option<Arc<ReadyVideoSummary>> {
        None
    }

    fn put(&self, _video_id: &str, _summary: Arc<ReadyVideoSummary>) {}

    fn invalidate(&self, _video_id: &str) {}
}

/// Port for signing CDN/edge URLs when redirecting segment requests to public storage/CDN origins.
#[async_trait]
pub trait EdgeUrlSigner: Send + Sync {
    async fn sign_url(&self, raw_url: &str, expires_in_secs: u64) -> CoreResult<String>;
    /// Optionally generates a deterministic prefix-scoped signed query string (e.g. CloudFront
    /// custom policy on `https://cdn.example.com/videos/<id>/cmaf/*`) valid for all files under
    /// that prefix during the bucket window.
    async fn sign_prefix_query(
        &self,
        _raw_prefix_wildcard_url: &str,
        _expires_in_secs: u64,
        _bucket_secs: u64,
    ) -> CoreResult<Option<String>> {
        Ok(None)
    }
    /// Applies a signed query string returned by [`Self::sign_prefix_query`] onto a target URL.
    fn apply_prefix_query(&self, raw_url: &str, prefix_query: &str) -> String {
        let trimmed = raw_url.trim();
        let q = prefix_query.trim().trim_start_matches(['?', '&']);
        if q.is_empty() {
            trimmed.to_string()
        } else if trimmed.contains('?') {
            format!("{trimmed}&{q}")
        } else {
            format!("{trimmed}?{q}")
        }
    }
    /// Returns `true` when returned URLs embed per-request expiring credentials and MUST NOT be
    /// cached publicly (`Cache-Control: private, no-store`).
    fn is_per_request_signed(&self) -> bool {
        false
    }
    /// Returns `true` when this signer actively signs URLs (returns `false` for [`NoopEdgeUrlSigner`]).
    fn is_active(&self) -> bool {
        true
    }
    /// Returns `true` when this signer supports wildcard prefix signing via [`Self::sign_prefix_query`].
    fn supports_prefix_signing(&self) -> bool {
        false
    }
}

/// Default pass-through [`EdgeUrlSigner`] that returns the unsigned public URL unchanged.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopEdgeUrlSigner;

#[async_trait]
impl EdgeUrlSigner for NoopEdgeUrlSigner {
    async fn sign_url(&self, raw_url: &str, _expires_in_secs: u64) -> CoreResult<String> {
        Ok(raw_url.to_string())
    }

    fn is_active(&self) -> bool {
        false
    }
}

/// Port for recording runtime HTTP, cache, upload, transcode, queue, and outbox metrics.
pub trait MetricsRecorder: Send + Sync {
    fn record_http_request(&self, _route: &str, _status: u16, _duration_secs: f64) {}
    fn record_cache_lookup(&self, _cache: &str, _hit: bool) {}
    fn record_rate_limit_rejected(&self, _scope_kind: &str) {}
    fn record_upload_bytes(&self, _method: &str, _bytes: u64) {}
    fn record_transcode_job(&self, _status: &str, _encoder: &str, _duration_secs: Option<f64>) {}
    fn record_queue_claim_wait(&self, _wait_secs: f64) {}
    fn record_webhook_outbox(&self, _outcome: &str) {}
    fn record_compute_dispatch(&self, _executor: &str, _outcome: &str) {}
    fn record_storage_error(&self, _op: &str) {}
    fn record_worker_staging_pressure(&self, _under_pressure: bool) {}
    fn record_worker_job_active(&self, _active: bool) {}
    fn record_worker_disk_deferral(&self) {}
    fn record_upload_resumed(&self, _bytes_saved: u64) {}
    fn record_expired_upload_reaped(&self) {}
    fn record_deletion_job(&self, _outcome: &str, _reclaimed_bytes: u64) {}
    fn record_manifest_singleflight_coalesced(&self) {}
    fn render_prometheus(&self) -> String {
        String::new()
    }
}

/// Default no-op [`MetricsRecorder`] for lightweight test harnesses and CLI defaults.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopMetricsRecorder;

impl MetricsRecorder for NoopMetricsRecorder {}

/// Cross-pod control-plane cluster synchronization event published over [`ClusterControlBus`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClusterEvent {
    StorageProfileChanged { profile_id: String, version: i64 },
    RuntimePolicyChanged { version: i64 },
    AuthPolicyChanged { version: i64 },
    ApiKeyRevoked { key_id: String },
    VideoInvalidated { video_id: String },
    VideoCancelled { video_id: String },
    ControlBusResynced,
}

/// Port for cross-pod cache invalidation, storage profile hot-reload, and job cancellation sync.
#[async_trait]
pub trait ClusterControlBus: Send + Sync {
    async fn publish(&self, event: ClusterEvent) -> CoreResult<()>;
    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<ClusterEvent>;
}

/// Single-process / multi-runtime-in-process [`ClusterControlBus`] backed by `tokio::sync::broadcast`.
#[derive(Clone)]
pub struct InProcessControlBus {
    tx: tokio::sync::broadcast::Sender<ClusterEvent>,
}

impl Default for InProcessControlBus {
    fn default() -> Self {
        let (tx, _) = tokio::sync::broadcast::channel(512);
        Self { tx }
    }
}

impl std::fmt::Debug for InProcessControlBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessControlBus").finish()
    }
}

#[async_trait]
impl ClusterControlBus for InProcessControlBus {
    async fn publish(&self, event: ClusterEvent) -> CoreResult<()> {
        let _ = self.tx.send(event);
        Ok(())
    }

    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<ClusterEvent> {
        self.tx.subscribe()
    }
}
