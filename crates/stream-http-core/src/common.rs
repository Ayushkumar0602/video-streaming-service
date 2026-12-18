//! Shared HTTP state, middleware, control-bus sync, and health/metrics helpers
//! used across both `stream-playback-api` and `stream-api` (Control Plane).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{MatchedPath, State};
use axum::http::{
    header, HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode,
};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response as AxumResponse};
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use sha2::{Digest, Sha256};
use stream_core::{
    AppConfig, AuthConfig, AuthContext, AuthMode, AuthPolicy, CancellationRegistry,
    ClusterControlBus, ClusterEvent, CoreError, CoreResult, ManifestCache, MetadataStore,
    MetricsRecorder, ReadyStatusCache, RuntimePolicySnapshot, StorageBackend, StorageResolver,
};
use subtle::ConstantTimeEq;
use tokio_util::sync::CancellationToken;
use tower_http::compression::{CompressionLayer, Predicate};
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};
use tower_http::trace::TraceLayer;

use crate::auth::{verify_playback_token_with_exp, HotReloadableAuthPolicy, PlaybackTokenSigner};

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

/// Builds a [`PlaybackTokenSigner`] from [`AuthConfig`] when `playback_signing_secret` is valid.
pub fn build_playback_signer(auth: &AuthConfig) -> Option<PlaybackTokenSigner> {
    auth.playback_signing_secret
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|secret| PlaybackTokenSigner::new(secret, auth.playback_token_ttl_secs).ok())
}

/// Returns the live [`HotReloadableAuthPolicy`] handle if mounted behind `auth`.
pub fn dynamic_auth(auth: &Arc<dyn AuthPolicy>) -> Option<&HotReloadableAuthPolicy> {
    auth.as_any()
        .and_then(|any| any.downcast_ref::<HotReloadableAuthPolicy>())
}

/// Returns effective `allow_public_streams` flag (dynamic policy overrides static startup config).
pub fn effective_allow_public_streams(auth: &Arc<dyn AuthPolicy>, cfg: &AppConfig) -> bool {
    dynamic_auth(auth)
        .map(HotReloadableAuthPolicy::allow_public_streams)
        .unwrap_or(cfg.auth.allow_public_streams)
}

/// Returns effective [`AuthMode`].
pub fn effective_auth_mode(auth: &Arc<dyn AuthPolicy>, cfg: &AppConfig) -> AuthMode {
    dynamic_auth(auth)
        .map(HotReloadableAuthPolicy::effective_mode)
        .unwrap_or(cfg.auth.mode)
}

/// Returns the effective [`PlaybackTokenSigner`] (dynamic runtime override or static startup).
pub async fn effective_playback_signer(
    auth: &Arc<dyn AuthPolicy>,
    static_signer: Option<&PlaybackTokenSigner>,
) -> Option<PlaybackTokenSigner> {
    if let Some(dyn_auth) = dynamic_auth(auth) {
        return dyn_auth.snapshot().await.playback_signer.clone();
    }
    static_signer.cloned()
}

/// Verifies a signed playback token against the active runtime or static signing secret.
pub async fn verify_playback_query_token(
    auth: &Arc<dyn AuthPolicy>,
    cfg: &AppConfig,
    video_id: &str,
    raw_token: &str,
) -> CoreResult<i64> {
    if let Some(dyn_auth) = dynamic_auth(auth) {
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
        return verify_playback_token_with_exp(secret, video_id, raw_token);
    }
    let Some(secret) = cfg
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
    verify_playback_token_with_exp(secret, video_id, raw_token)
}

/// Resolves a storage backend for `location`, triggering an immediate DB resync on cache miss
/// while immediately failing closed on cross-tenant ownership violations (`403 Forbidden`).
pub async fn resolve_storage_with_sync(
    storage_resolver: &Arc<dyn StorageResolver>,
    location: &str,
    tenant_id: Option<&str>,
) -> CoreResult<Arc<dyn StorageBackend>> {
    match storage_resolver.resolve_for_tenant(location, tenant_id) {
        Ok(storage) => Ok(storage),
        Err(err @ CoreError::Forbidden(_)) => Err(err),
        Err(_) => {
            let _ = storage_resolver.sync_from_store().await;
            storage_resolver.resolve_for_tenant(location, tenant_id)
        }
    }
}

/// Dependencies required by [`spawn_control_bus_listener`] for cross-pod cache/policy sync.
pub struct ControlBusSyncDeps {
    pub control_bus: Arc<dyn ClusterControlBus>,
    pub ready_cache: Arc<dyn ReadyStatusCache>,
    pub manifest_cache: Arc<dyn ManifestCache>,
    pub storage_resolver: Arc<dyn StorageResolver>,
    pub metadata: Arc<dyn MetadataStore>,
    pub runtime_policy: RuntimePolicyCache,
    pub cancellations: Option<Arc<CancellationRegistry>>,
    pub auth: Arc<dyn AuthPolicy>,
}

/// Spawns a background listener reacting to cross-pod [`ClusterEvent`] notifications for
/// instant cache invalidation, storage profile reload, auth policy sync, and optional cancellation.
pub fn spawn_control_bus_listener(
    deps: ControlBusSyncDeps,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let mut rx = deps.control_bus.subscribe();
    let ready_cache = deps.ready_cache;
    let manifest_cache = deps.manifest_cache;
    let storage_resolver = deps.storage_resolver;
    let metadata = deps.metadata;
    let runtime_policy = deps.runtime_policy;
    let cancellations = deps.cancellations;
    let auth = deps.auth;

    tokio::spawn(async move {
        let fallback_period = Duration::from_secs(60);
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
                    if let Some(dyn_auth) = dynamic_auth(&auth) {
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
                        if let Some(dyn_auth) = dynamic_auth(&auth) {
                            let _ = dyn_auth.sync_from_store().await;
                        }
                        manifest_cache.invalidate_all();
                    }
                    Ok(ClusterEvent::ApiKeyRevoked { key_id }) => {
                        if let Some(dyn_auth) = dynamic_auth(&auth) {
                            dyn_auth.evict_api_key(&key_id).await;
                        }
                    }
                    Ok(ClusterEvent::VideoInvalidated { video_id }) => {
                        ready_cache.invalidate(&video_id);
                        manifest_cache.invalidate_video(&video_id);
                    }
                    Ok(ClusterEvent::VideoCancelled { video_id }) => {
                        if let Some(ref cancel_reg) = cancellations {
                            cancel_reg.cancel(&video_id);
                        }
                        ready_cache.invalidate(&video_id);
                        manifest_cache.invalidate_video(&video_id);
                    }
                    Ok(ClusterEvent::ControlBusResynced)
                    | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        sync_all_control_bus_state(
                            &storage_resolver,
                            &runtime_policy,
                            &metadata,
                            &ready_cache,
                            &manifest_cache,
                            &auth,
                        )
                        .await;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    })
}

async fn sync_all_control_bus_state(
    storage_resolver: &Arc<dyn StorageResolver>,
    runtime_policy: &RuntimePolicyCache,
    metadata: &Arc<dyn MetadataStore>,
    ready_cache: &Arc<dyn ReadyStatusCache>,
    manifest_cache: &Arc<dyn ManifestCache>,
    auth: &Arc<dyn AuthPolicy>,
) {
    let _ = storage_resolver.sync_from_store().await;
    let _ = runtime_policy.sync_from_store(&**metadata).await;
    ready_cache.invalidate_all();
    manifest_cache.invalidate_all();
    if let Some(dyn_auth) = dynamic_auth(auth) {
        let _ = dyn_auth.sync_from_store().await;
    }
}

fn is_token_query_key(raw_key: &str) -> bool {
    let bytes = raw_key.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            ) {
                decoded.push(((hi << 4) | lo) as u8);
                i += 3;
                continue;
            }
        }
        decoded.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    decoded.eq_ignore_ascii_case(b"token")
}

/// Redacts `token` query parameter values from a request URI before logging or tracing.
pub fn redact_uri_for_logs(uri: &str) -> String {
    let Some((path, rest)) = uri.split_once('?') else {
        return uri.to_string();
    };
    let (query, frag) = match rest.split_once('#') {
        Some((q, f)) => (q, Some(f)),
        None => (rest, None),
    };
    if query.is_empty() {
        return uri.to_string();
    }
    let redacted_query: String = query
        .split('&')
        .map(|pair| match pair.split_once('=') {
            Some((key, _)) if is_token_query_key(key) => "token=REDACTED".to_string(),
            _ => pair.to_string(),
        })
        .collect::<Vec<_>>()
        .join("&");
    match frag {
        Some(f) => format!("{path}?{redacted_query}#{f}"),
        None => format!("{path}?{redacted_query}"),
    }
}

/// Shared configuration/policy context used by HTTP security-header and CORS layers.
#[derive(Clone)]
pub struct HttpMiddlewareState {
    pub config: AppConfig,
    pub runtime_policy: RuntimePolicyCache,
    pub storage_resolver: Arc<dyn StorageResolver>,
}

/// Applies shared no-cache, security-header, compression, tracing, and CORS layers to `router`.
pub fn apply_http_layers(router: Router, state: HttpMiddlewareState) -> Router {
    let cors = build_cors_layer_with_security(
        &state.config.server.cors_allowed_origins,
        state.config.security.hardened,
    );
    router
        .layer(middleware::from_fn(web_no_cache_middleware))
        .layer(middleware::from_fn_with_state(
            state,
            security_headers_middleware,
        ))
        .layer(CompressionLayer::new().compress_when(CompressTextAndManifests))
        .layer(
            TraceLayer::new_for_http().make_span_with(|req: &Request<Body>| {
                let redacted_uri = redact_uri_for_logs(&req.uri().to_string());
                tracing::debug_span!(
                    "request",
                    method = %req.method(),
                    uri = %redacted_uri,
                    version = ?req.version(),
                )
            }),
        )
        .layer(cors)
}

fn sanitize_csp_origin(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parsed = reqwest::Url::parse(trimmed).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?;
    Some(match parsed.port() {
        Some(port) => format!("{}://{host}:{port}", parsed.scheme()),
        None => format!("{}://{host}", parsed.scheme()),
    })
}

/// Returns `true` when `peer_addr` belongs to one of `trusted_proxy_cidrs`.
pub fn is_trusted_proxy_ip(
    peer_addr: Option<std::net::SocketAddr>,
    trusted_proxy_cidrs: &[String],
) -> bool {
    if trusted_proxy_cidrs.is_empty() {
        return false;
    }
    let Some(addr) = peer_addr else {
        return false;
    };
    let ip = stream_core::normalize_ip(addr.ip());
    trusted_proxy_cidrs.iter().any(|raw| {
        raw.trim()
            .parse::<stream_core::IpCidr>()
            .is_ok_and(|cidr| cidr.contains(ip))
    })
}

tokio::task_local! {
    static REQUEST_PEER_ADDR: Option<std::net::SocketAddr>;
}

/// Returns the remote socket address of the current Axum request when inside `security_headers_middleware`.
pub fn current_request_peer_addr() -> Option<std::net::SocketAddr> {
    REQUEST_PEER_ADDR.try_with(|addr| *addr).ok().flatten()
}

fn split_outside_quotes(input: &str, delim: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut in_quotes = false;
    let mut escaped = false;
    for (idx, ch) in input.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_quotes => escaped = true,
            '"' => in_quotes = !in_quotes,
            c if c == delim && !in_quotes => {
                parts.push(input[start..idx].trim());
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }
    parts.push(input[start..].trim());
    parts
}

fn parse_rfc7239_forwarded_proto(raw: &str) -> Option<&'static str> {
    // Parse RFC 7239 Forwarded elements right-to-left (rightmost proxy hop first),
    // splitting both comma elements and semicolon parameters outside double quotes.
    for element in split_outside_quotes(raw, ',').into_iter().rev() {
        for param in split_outside_quotes(element, ';') {
            if let Some((key, val)) = param.split_once('=') {
                if key.trim().eq_ignore_ascii_case("proto") {
                    let clean = val.trim().trim_matches('"');
                    if clean.eq_ignore_ascii_case("https") {
                        return Some("https");
                    }
                    if clean.eq_ignore_ascii_case("http") {
                        return Some("http");
                    }
                }
            }
        }
    }
    None
}

/// Extracts the rightmost valid forwarding protocol (`"http"` or `"https"`) when
/// `trust_proxy_headers` is `true`, parsing `X-Forwarded-Proto` and RFC 7239 `Forwarded`.
pub fn extract_forwarded_proto(
    headers: &HeaderMap,
    trust_proxy_headers: bool,
) -> Option<&'static str> {
    if !trust_proxy_headers {
        return None;
    }
    for value in headers.get_all("forwarded").iter().rev() {
        if let Ok(raw) = value.to_str() {
            if let Some(proto) = parse_rfc7239_forwarded_proto(raw) {
                return Some(proto);
            }
        }
    }
    for value in headers.get_all("x-forwarded-proto").iter().rev() {
        if let Ok(raw) = value.to_str() {
            for hop in raw.rsplit(',') {
                let clean = hop.trim();
                if clean.eq_ignore_ascii_case("https") {
                    return Some("https");
                }
                if clean.eq_ignore_ascii_case("http") {
                    return Some("http");
                }
                // Stop at first invalid/unparseable rightmost hop instead of walking left into client-spoofed values.
                if !clean.is_empty() {
                    return None;
                }
            }
        }
    }
    None
}

/// Returns `true` when the request URI or trusted forwarding headers indicate HTTPS.
pub fn is_https_request(
    headers: &HeaderMap,
    uri: &axum::http::Uri,
    trust_proxy_headers: bool,
) -> bool {
    if uri
        .scheme_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("https"))
    {
        return true;
    }
    extract_forwarded_proto(headers, trust_proxy_headers) == Some("https")
}

async fn security_headers_middleware(
    State(state): State<HttpMiddlewareState>,
    req: Request<Body>,
    next: Next,
) -> AxumResponse {
    let peer_addr = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|axum::extract::ConnectInfo(addr)| *addr);
    let path = req.uri().path().to_string();
    let trust_proxy = is_trusted_proxy_ip(peer_addr, &state.config.server.trusted_proxies);
    let is_https = is_https_request(req.headers(), req.uri(), trust_proxy);
    let policy_snap = state.runtime_policy.get().await;
    let policy_sec = &policy_snap.security;
    let mut response = REQUEST_PEER_ADDR.scope(peer_addr, next.run(req)).await;
    let headers = response.headers_mut();

    if path.starts_with("/streams/") && !headers.contains_key("timing-allow-origin") {
        headers.insert(
            HeaderName::from_static("timing-allow-origin"),
            HeaderValue::from_static("*"),
        );
    }

    if !headers.contains_key(header::X_CONTENT_TYPE_OPTIONS) {
        headers.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
    }
    if !headers.contains_key("referrer-policy") {
        headers.insert(
            HeaderName::from_static("referrer-policy"),
            HeaderValue::from_static("strict-origin-when-cross-origin"),
        );
    }

    let ancestors = if policy_snap.version > 0 || !policy_sec.embed_frame_ancestors.is_empty() {
        &policy_sec.embed_frame_ancestors
    } else {
        &state.config.security.embed_frame_ancestors
    };
    let clean_ancestors: Vec<String> = ancestors
        .iter()
        .filter_map(|a| {
            let t = a.trim();
            if t.is_empty() || t.contains(';') || t.contains('\r') || t.contains('\n') {
                None
            } else {
                Some(t.to_string())
            }
        })
        .collect();
    let is_admin_route = path.starts_with("/admin") || path.starts_with("/v1/admin");
    let frame_ancestors_val = if is_admin_route {
        "'none'".to_string()
    } else if clean_ancestors.is_empty() {
        "'self'".to_string()
    } else {
        clean_ancestors.join(" ")
    };

    if !headers.contains_key(header::X_FRAME_OPTIONS)
        && (is_admin_route || clean_ancestors.is_empty())
    {
        headers.insert(
            header::X_FRAME_OPTIONS,
            HeaderValue::from_static("SAMEORIGIN"),
        );
    }

    let effective_hsts = if policy_snap.version > 0 {
        policy_sec.enable_hsts
    } else {
        state.config.security.enable_hsts && policy_sec.enable_hsts
    };
    let enable_hsts = effective_hsts && state.config.security.hsts_max_age_secs > 0 && is_https;
    if enable_hsts && !headers.contains_key(header::STRICT_TRANSPORT_SECURITY) {
        let hsts_val = format!(
            "max-age={}; includeSubDomains",
            state.config.security.hsts_max_age_secs
        );
        if let Ok(val) = HeaderValue::from_str(&hsts_val) {
            headers.insert(header::STRICT_TRANSPORT_SECURITY, val);
        }
    }

    if !headers.contains_key(header::CONTENT_SECURITY_POLICY) {
        let mut origins: Vec<String> = Vec::new();
        let mut push_origin = |raw: &str| {
            if let Some(origin) = sanitize_csp_origin(raw) {
                if !origins.contains(&origin) {
                    origins.push(origin);
                }
            }
        };
        if let Some(ref pub_url) = state.config.storage.public_base_url {
            push_origin(pub_url);
        } else if let Some(ref s3_ep) = state.config.storage.s3_endpoint {
            if let Ok(parsed) = reqwest::Url::parse(s3_ep.trim()) {
                let is_internal_host = parsed.host_str().is_some_and(|h| {
                    stream_core::is_loopback_host(h)
                        || h.ends_with(".internal")
                        || h.ends_with(".local")
                        || h.parse::<std::net::IpAddr>()
                            .is_ok_and(stream_core::is_forbidden_ssrf_ip)
                });
                if !is_internal_host {
                    push_origin(s3_ep);
                }
            }
        }
        for origin in state.storage_resolver.active_storage_origins() {
            push_origin(&origin);
        }
        let extra_origins =
            if policy_snap.version > 0 || !policy_sec.csp_extra_media_origins.is_empty() {
                &policy_sec.csp_extra_media_origins
            } else {
                &state.config.security.csp_extra_media_origins
            };
        for extra in extra_origins {
            push_origin(extra);
        }

        let origin_suffix = if origins.is_empty() {
            String::new()
        } else {
            format!(" {}", origins.join(" "))
        };
        let csp = format!(
            "default-src 'self'; script-src 'self'; worker-src 'self' blob:; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:{origin_suffix}; media-src 'self' blob:{origin_suffix}; connect-src 'self'{origin_suffix}; base-uri 'self'; form-action 'self'; object-src 'none'; frame-ancestors {frame_ancestors_val}"
        );
        if let Ok(val) = HeaderValue::from_str(&csp) {
            headers.insert(header::CONTENT_SECURITY_POLICY, val);
        }
    }

    response
}

async fn web_no_cache_middleware(req: Request<Body>, next: Next) -> AxumResponse {
    let path = req.uri().path().to_string();
    let is_api_or_stream = path.starts_with("/v1/")
        || path.starts_with("/streams/")
        || path.starts_with("/healthz")
        || path == "/metrics"
        || path.starts_with("/watch/");
    let mut response = next.run(req).await;
    if !is_api_or_stream && !response.headers().contains_key(header::CACHE_CONTROL) {
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-cache, must-revalidate"),
        );
    }
    response
}

/// Selective compression predicate that compresses only text and streaming manifest responses
/// while skipping `304`, `206` partial content, any `Content-Range` response, and binary media.
#[derive(Clone, Copy, Debug, Default)]
pub struct CompressTextAndManifests;

impl Predicate for CompressTextAndManifests {
    fn should_compress<B>(&self, response: &Response<B>) -> bool {
        let status = response.status();
        if status == StatusCode::NOT_MODIFIED
            || status == StatusCode::PARTIAL_CONTENT
            || response.headers().contains_key(header::CONTENT_RANGE)
        {
            return false;
        }

        let Some(ct) = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
        else {
            return false;
        };

        let media_type = ct.split(';').next().unwrap_or("").trim();
        media_type.eq_ignore_ascii_case("application/vnd.apple.mpegurl")
            || media_type.eq_ignore_ascii_case("application/dash+xml")
            || media_type.eq_ignore_ascii_case("application/json")
            || media_type.eq_ignore_ascii_case("application/javascript")
            || media_type
                .get(..5)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("text/"))
    }
}

/// Axum middleware recording HTTP request latency and status counts via [`MetricsRecorder`].
pub async fn http_metrics_middleware(
    State(metrics): State<Arc<dyn MetricsRecorder>>,
    matched_path: Option<MatchedPath>,
    req: Request<Body>,
    next: Next,
) -> AxumResponse {
    let route = matched_path
        .as_ref()
        .map(MatchedPath::as_str)
        .unwrap_or("unmatched")
        .to_string();
    let started = Instant::now();
    let response = next.run(req).await;
    metrics.record_http_request(
        &route,
        response.status().as_u16(),
        started.elapsed().as_secs_f64(),
    );
    response
}

/// Builds the configured CORS layer for public API and playback routers.
pub fn build_cors_layer(allowed_origins: &[String]) -> CorsLayer {
    build_cors_layer_with_security(allowed_origins, false)
}

/// Builds the configured CORS layer, failing closed on empty origin lists when `hardened` is `true`.
pub fn build_cors_layer_with_security(allowed_origins: &[String], hardened: bool) -> CorsLayer {
    let mut has_explicit_origins = false;
    let allow_origin = if allowed_origins.is_empty() {
        if hardened {
            tracing::warn!(
                "cors_allowed_origins is empty in hardened mode; denying cross-origin requests"
            );
            AllowOrigin::list(Vec::<HeaderValue>::new())
        } else {
            AllowOrigin::any()
        }
    } else if allowed_origins.iter().any(|o| o.trim() == "*") {
        AllowOrigin::any()
    } else {
        let mut origins = Vec::new();
        for raw in allowed_origins {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            match HeaderValue::from_str(trimmed) {
                Ok(val) => origins.push(val),
                Err(err) => {
                    tracing::warn!(
                        origin = trimmed,
                        error = %err,
                        "ignoring invalid CORS allowed origin"
                    );
                }
            }
        }
        if origins.is_empty() {
            tracing::warn!(
                "all configured cors_allowed_origins entries were invalid; denying cross-origin requests"
            );
        } else {
            has_explicit_origins = true;
        }
        AllowOrigin::list(origins)
    };

    let mut layer = CorsLayer::new()
        .allow_origin(allow_origin)
        .allow_methods([
            Method::GET,
            Method::HEAD,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers(AllowHeaders::list([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::ACCEPT,
            header::ORIGIN,
            header::CACHE_CONTROL,
            header::PRAGMA,
            header::RANGE,
            header::IF_RANGE,
            header::IF_NONE_MATCH,
            HeaderName::from_static("x-api-key"),
            HeaderName::from_static("x-admin-token"),
            HeaderName::from_static("x-playback-token"),
            HeaderName::from_static("x-requested-with"),
            HeaderName::from_static("idempotency-key"),
            HeaderName::from_static("tus-resumable"),
            HeaderName::from_static("upload-length"),
            HeaderName::from_static("upload-offset"),
            HeaderName::from_static("upload-metadata"),
            HeaderName::from_static("x-http-method-override"),
        ]))
        .expose_headers([
            HeaderName::from_static("tus-resumable"),
            HeaderName::from_static("upload-offset"),
            HeaderName::from_static("upload-length"),
            HeaderName::from_static("idempotent-replayed"),
            header::LOCATION,
            header::ETAG,
            header::CONTENT_RANGE,
            header::ACCEPT_RANGES,
            header::CONTENT_LENGTH,
            header::RETRY_AFTER,
        ]);

    if has_explicit_origins {
        // Never enable allow_credentials(true) when AllowOrigin::any() is used (tower-http panics).
        layer = layer.allow_credentials(true);
    }

    layer
}

/// Returns `true` when `/metrics` should be exposed on the public listener.
pub fn public_metrics_exposed(config: &AppConfig) -> bool {
    let has_token = config
        .observability
        .metrics_auth_token
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    config.security.public_expose_admin
        || (!config.security.hardened && config.security.admin_listen_addr.is_none() && has_token)
}

/// Response payload returned by `GET /healthz/live`.
#[derive(Debug, Serialize)]
pub struct LivenessResponse {
    pub status: &'static str,
}

/// Response payload returned by `GET /healthz/ready`.
#[derive(Debug, Serialize)]
pub struct ReadinessResponse {
    pub status: &'static str,
    pub database: &'static str,
}

/// `GET /healthz/live` fast process-liveness probe (performs zero database/storage calls).
pub async fn healthz_live() -> Json<LivenessResponse> {
    Json(LivenessResponse { status: "alive" })
}

/// Shared readiness probe checking graceful shutdown drain state and database health.
pub async fn probe_readiness(
    shutting_down: &AtomicBool,
    readiness_timeout_ms: u64,
    metadata: &dyn MetadataStore,
) -> (StatusCode, Json<ReadinessResponse>) {
    if shutting_down.load(Ordering::Acquire) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadinessResponse {
                status: "draining",
                database: "skipped",
            }),
        );
    }

    let timeout = Duration::from_millis(readiness_timeout_ms.max(1));
    match tokio::time::timeout(timeout, metadata.health_check()).await {
        Ok(Ok(())) => (
            StatusCode::OK,
            Json(ReadinessResponse {
                status: "ready",
                database: "ok",
            }),
        ),
        Ok(Err(_)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadinessResponse {
                status: "unready",
                database: "error",
            }),
        ),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadinessResponse {
                status: "unready",
                database: "timeout",
            }),
        ),
    }
}

fn constant_time_hash_eq(a: &[u8], b: &[u8]) -> bool {
    let digest_a = Sha256::digest(a);
    let digest_b = Sha256::digest(b);
    bool::from(digest_a.ct_eq(&digest_b))
}

/// Shared Prometheus `0.0.4` exposition responder enforcing `metrics_enabled` and constant-time Bearer token auth.
pub fn render_prometheus_response(
    metrics: &dyn MetricsRecorder,
    metrics_enabled: bool,
    metrics_auth_token: Option<&str>,
    headers: &HeaderMap,
) -> AxumResponse {
    if !metrics_enabled {
        return StatusCode::NOT_FOUND.into_response();
    }

    if let Some(expected) = metrics_auth_token.map(str::trim).filter(|s| !s.is_empty()) {
        let provided = auth_context_from_headers(headers).bearer_token;
        let authorized = provided
            .as_deref()
            .is_some_and(|tok| constant_time_hash_eq(tok.as_bytes(), expected.as_bytes()));
        if !authorized {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"))],
                "unauthorized",
            )
                .into_response();
        }
    }

    let body = metrics.render_prometheus();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

/// Builds a lightweight HTTP router for standalone worker nodes exposing `/healthz`, `/healthz/live`, and `/metrics`.
pub fn build_worker_metrics_router(
    metrics: Arc<dyn MetricsRecorder>,
    metrics_enabled: bool,
    metrics_auth_token: Option<String>,
) -> Router {
    #[derive(Clone)]
    struct WorkerMetricsState {
        metrics: Arc<dyn MetricsRecorder>,
        metrics_enabled: bool,
        metrics_auth_token: Option<String>,
    }

    let state = WorkerMetricsState {
        metrics,
        metrics_enabled,
        metrics_auth_token,
    };

    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/healthz/live", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(
                |State(st): State<WorkerMetricsState>, headers: HeaderMap| async move {
                    render_prometheus_response(
                        st.metrics.as_ref(),
                        st.metrics_enabled,
                        st.metrics_auth_token.as_deref(),
                        &headers,
                    )
                },
            ),
        )
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwarded_parser_respects_quoted_commas_and_semicolons() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "forwarded",
            HeaderValue::from_static(r#"for="192.0.2.1,proto=http";proto=https, by="edge,1""#),
        );
        assert_eq!(extract_forwarded_proto(&headers, true), Some("https"));

        headers.insert(
            "forwarded",
            HeaderValue::from_static(r#"proto=https;for="Hop;proto=http", for=edge;proto=http"#),
        );
        assert_eq!(extract_forwarded_proto(&headers, true), Some("http"));
    }

    #[test]
    fn public_metrics_exposed_respects_dual_listener_hardened_isolation() {
        let mut cfg = AppConfig::default();
        cfg.observability.metrics_auth_token = Some("scrape-secret".into());
        cfg.security.public_expose_admin = false;
        cfg.security.admin_listen_addr = Some("0.0.0.0:9090".into());
        cfg.security.hardened = true;
        assert!(!public_metrics_exposed(&cfg));

        cfg.security.admin_listen_addr = None;
        assert!(!public_metrics_exposed(&cfg));

        cfg.security.hardened = false;
        assert!(public_metrics_exposed(&cfg));
    }
}
