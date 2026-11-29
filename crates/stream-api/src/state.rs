//! Shared application state and request authentication context extraction.

use std::sync::Arc;

use axum::http::{header, HeaderMap};
use stream_core::{
    AppConfig, AuthContext, AuthPolicy, DiagnosticsLogStore, EdgeUrlSigner, JobQueue,
    ManifestCache, MetadataStore, ReadyStatusCache, StorageBackend,
};
use stream_media::MediaCapabilities;
use stream_worker::CancellationRegistry;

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
