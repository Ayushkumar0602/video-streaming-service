//! HTTP route registration for `/healthz`, `/v1/videos`, `/v1/uploads`, and `/streams`.

pub mod admin_ops;
pub mod auth_admin;
pub mod blueprints;
pub mod health;
pub mod internal_workers;
pub mod manifest;
pub mod storage;
pub mod streams;
pub mod uploads;
pub mod videos;

use std::path::PathBuf;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, MatchedPath, State};
use axum::http::{header, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect, Response as AxumResponse};
use axum::routing::{any, get, options, post};
use axum::Router;
use tower_http::compression::{CompressionLayer, Predicate};
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;

use crate::rate_limit::rate_limit_middleware;
use crate::AppState;

fn health_probe_routes() -> Router<AppState> {
    Router::new()
        .route("/healthz", get(health::healthz))
        .route("/healthz/live", get(health::healthz_live))
        .route("/healthz/ready", get(health::healthz_ready))
}

fn health_routes() -> Router<AppState> {
    health_probe_routes().route("/metrics", get(health::metrics))
}

fn public_metrics_exposed(state: &AppState) -> bool {
    state.config.security.public_expose_admin
        || state
            .config
            .observability
            .metrics_auth_token
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
}

fn admin_control_plane_routes() -> Router<AppState> {
    Router::new()
        .merge(storage::routes())
        .merge(manifest::routes())
        .merge(admin_ops::routes())
        .merge(auth_admin::router())
}

async fn not_found_handler() -> StatusCode {
    StatusCode::NOT_FOUND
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

fn apply_router_layers(router: Router, state: &AppState) -> Router {
    let cors = build_cors_layer(&state.config.server.cors_allowed_origins);
    router
        .layer(middleware::from_fn(web_no_cache_middleware))
        .layer(middleware::from_fn_with_state(
            state.clone(),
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

/// Builds the base API router containing `/healthz`, `/v1/videos*`, `/v1/uploads*`,
/// and (when `security.public_expose_admin = true`) admin control-plane routes.
///
/// Stream delivery routes (`/streams/*`) and middleware layers are merged on top by `build_router`.
pub fn base_api_router(state: AppState) -> Router {
    let expose_admin = state.config.security.public_expose_admin;

    let upload_routes = Router::new()
        .route(
            "/v1/uploads/{upload_id}",
            options(uploads::tus_options)
                .head(uploads::head_upload)
                .patch(uploads::patch_upload)
                .put(uploads::put_upload),
        )
        .route(
            "/v1/uploads/{upload_id}/parts",
            post(uploads::presign_upload_parts),
        )
        .route(
            "/v1/uploads/{upload_id}/progress",
            post(uploads::report_upload_progress),
        )
        .route(
            "/v1/uploads/{upload_id}/complete",
            post(uploads::complete_upload),
        )
        .layer(DefaultBodyLimit::disable());

    let mut control_plane_routes = Router::new()
        .route(
            "/v1/videos",
            options(uploads::tus_options)
                .post(uploads::create_video)
                .get(videos::list_videos),
        )
        .route(
            "/v1/videos/{id}",
            get(videos::get_video).delete(videos::delete_video),
        )
        .route(
            "/v1/videos/{id}/playback-session",
            post(videos::issue_playback_cookie),
        )
        .merge(upload_routes);

    if expose_admin {
        control_plane_routes = control_plane_routes.merge(admin_control_plane_routes());
    }

    let control_plane_routes = control_plane_routes.layer(middleware::from_fn_with_state(
        state.clone(),
        rate_limit_middleware,
    ));

    let mut router = if public_metrics_exposed(&state) {
        health_routes()
    } else {
        health_probe_routes()
    }
    .route("/watch/{id}", get(videos::watch_video))
    .route(
        "/v1/videos/{id}/abr-config",
        get(streams::get_video_abr_config),
    );
    if expose_admin {
        router = router.route("/v1/diagnostics/logs", get(health::diagnostics_logs));
    }

    router
        .merge(control_plane_routes)
        .merge(internal_workers::routes())
        .layer(middleware::from_fn_with_state(
            state.clone(),
            http_metrics_middleware,
        ))
        .with_state(state)
}

/// Builds the full public HTTP router combining API routes, `/streams/*` delivery routes,
/// CORS and tracing middleware, and optional static web UI serving.
pub fn build_router(state: AppState, web_dir: Option<PathBuf>) -> Router {
    let stream_routes = Router::new()
        .route("/streams/{id}/master.m3u8", get(streams::get_master_m3u8))
        .route("/streams/{id}/manifest.mpd", get(streams::get_manifest_mpd))
        .route(
            "/streams/{id}/encryption.key",
            get(streams::get_encryption_key),
        )
        .route("/streams/{id}/{*path}", get(streams::get_stream_artifact))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            http_metrics_middleware,
        ))
        .with_state(state.clone());

    let mut router = base_api_router(state.clone()).merge(stream_routes);

    if !state.config.security.public_expose_admin {
        router = router
            .route("/admin", any(not_found_handler))
            .route("/admin/", any(not_found_handler))
            .route("/admin/{*path}", any(not_found_handler))
            .route("/v1/admin", any(not_found_handler))
            .route("/v1/admin/", any(not_found_handler))
            .route("/v1/admin/{*path}", any(not_found_handler))
            .route("/v1/storage", any(not_found_handler))
            .route("/v1/storage/", any(not_found_handler))
            .route("/v1/storage/{*path}", any(not_found_handler))
            .route("/v1/audit/events", any(not_found_handler))
            .route("/v1/diagnostics/logs", any(not_found_handler));
        if !public_metrics_exposed(&state) {
            router = router.route("/metrics", any(not_found_handler));
        }
    }

    if let Some(dir) = web_dir {
        if state.config.security.public_expose_admin {
            let admin_dir = dir.join("admin");
            if admin_dir.is_dir() {
                router = router
                    .nest_service("/admin", ServeDir::new(admin_dir))
                    .layer(middleware::from_fn(redirect_bare_admin_middleware));
            }
        }
        if dir.exists() {
            router = router.fallback_service(ServeDir::new(dir));
        }
    }

    apply_router_layers(router, &state)
}

/// Builds the dedicated admin control-plane HTTP router serving health probes, metrics,
/// diagnostics logs, storage/audit/manifest/admin-ops endpoints, and optional `/admin` static UI.
pub fn build_admin_router(state: AppState, web_dir: Option<PathBuf>) -> Router {
    let rate_limited_admin = admin_control_plane_routes().layer(middleware::from_fn_with_state(
        state.clone(),
        rate_limit_middleware,
    ));

    let mut router = health_routes()
        .route("/v1/diagnostics/logs", get(health::diagnostics_logs))
        .merge(rate_limited_admin)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            http_metrics_middleware,
        ))
        .with_state(state.clone());

    if let Some(dir) = web_dir {
        let admin_dir = dir.join("admin");
        if admin_dir.is_dir() {
            router = router
                .route("/", get(|| async { Redirect::temporary("/admin/") }))
                .nest_service("/admin", ServeDir::new(admin_dir))
                .layer(middleware::from_fn(redirect_bare_admin_middleware));
        }
    }

    apply_router_layers(router, &state)
}

async fn redirect_bare_admin_middleware(req: Request<Body>, next: Next) -> AxumResponse {
    if req.uri().path() == "/admin" && matches!(*req.method(), Method::GET | Method::HEAD) {
        return Redirect::permanent("/admin/").into_response();
    }
    next.run(req).await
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

pub(crate) fn is_trusted_proxy_ip(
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

fn request_peer_is_trusted_proxy(req: &Request<Body>, trusted_proxy_cidrs: &[String]) -> bool {
    let peer_addr = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|axum::extract::ConnectInfo(addr)| *addr);
    is_trusted_proxy_ip(peer_addr, trusted_proxy_cidrs)
}

pub(crate) fn is_https_request(
    headers: &axum::http::HeaderMap,
    uri: &axum::http::Uri,
    trust_proxy_headers: bool,
) -> bool {
    if uri
        .scheme_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("https"))
    {
        return true;
    }
    if !trust_proxy_headers {
        return false;
    }
    if headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .next()
                .map(str::trim)
                .is_some_and(|proto| proto.eq_ignore_ascii_case("https"))
        })
    {
        return true;
    }
    headers
        .get("forwarded")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.to_ascii_lowercase().contains("proto=https"))
}

async fn security_headers_middleware(
    State(state): State<AppState>,
    req: Request<Body>,
    next: Next,
) -> AxumResponse {
    let path = req.uri().path().to_string();
    let trust_proxy = request_peer_is_trusted_proxy(&req, &state.config.server.trusted_proxies);
    let is_https = is_https_request(req.headers(), req.uri(), trust_proxy);
    let policy_snap = state.runtime_policy.get().await;
    let policy_sec = &policy_snap.security;
    let mut response = next.run(req).await;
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
    let frame_ancestors_val = if clean_ancestors.is_empty() {
        "'self'".to_string()
    } else {
        clean_ancestors.join(" ")
    };

    if !headers.contains_key(header::X_FRAME_OPTIONS)
        && (path.starts_with("/admin") || clean_ancestors.is_empty())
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
        }
        if let Some(ref s3_ep) = state.config.storage.s3_endpoint {
            push_origin(s3_ep);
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
            "default-src 'self'; script-src 'self' https://cdn.jsdelivr.net; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:{origin_suffix}; media-src 'self' blob:{origin_suffix}; connect-src 'self'{origin_suffix}; object-src 'none'; frame-ancestors {frame_ancestors_val}"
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

async fn http_metrics_middleware(
    State(state): State<AppState>,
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
    state.metrics.record_http_request(
        &route,
        response.status().as_u16(),
        started.elapsed().as_secs_f64(),
    );
    response
}

fn build_cors_layer(allowed_origins: &[String]) -> CorsLayer {
    let mut has_explicit_origins = false;
    let allow_origin = if allowed_origins.is_empty()
        || allowed_origins.iter().any(|o| o.trim() == "*")
    {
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
        .allow_headers(AllowHeaders::mirror_request())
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
