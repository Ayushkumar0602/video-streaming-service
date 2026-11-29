//! Shared application state and request authentication context extraction.

use std::sync::Arc;

use axum::http::{header, HeaderMap};
use stream_core::{
    AppConfig, AuthContext, AuthPolicy, DiagnosticsLogStore, EdgeUrlSigner, JobQueue,
    ManifestCache, MetadataStore, ReadyStatusCache, StorageBackend,
};
use stream_media::MediaCapabilities;
use stream_worker::CancellationRegistry;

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
    pub metadata: Arc<dyn MetadataStore>,
    pub queue: Arc<dyn JobQueue>,
    pub auth: Arc<dyn AuthPolicy>,
    pub cancellations: Arc<CancellationRegistry>,
    pub capabilities: MediaCapabilities,
    pub diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
    pub manifest_cache: Arc<dyn ManifestCache>,
    pub ready_cache: Arc<dyn ReadyStatusCache>,
    pub url_signer: Arc<dyn EdgeUrlSigner>,
    pub rate_limiter: Arc<TokenBucketRateLimiter>,
    pub idempotency_locks: IdempotencyLockPool,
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
