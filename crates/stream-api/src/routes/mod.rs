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
use axum::response::{Redirect, Response as AxumResponse};
use axum::routing::{any, get, options, post};
use axum::Router;
use tower_http::compression::{CompressionLayer, Predicate};
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;

use crate::rate_limit::rate_limit_middleware;
use crate::AppState;

fn health_routes() -> Router<AppState> {
    Router::new()
        .route("/healthz", get(health::healthz))
        .route("/healthz/live", get(health::healthz_live))
        .route("/healthz/ready", get(health::healthz_ready))
        .route("/metrics", get(health::metrics))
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

fn apply_router_layers(router: Router, state: &AppState) -> Router {
    let cors = build_cors_layer(&state.config.server.cors_allowed_origins);
    router
        .layer(middleware::from_fn(web_no_cache_middleware))
        .layer(CompressionLayer::new().compress_when(CompressTextAndManifests))
        .layer(TraceLayer::new_for_http())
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
        .merge(upload_routes);

    if expose_admin {
        control_plane_routes = control_plane_routes.merge(admin_control_plane_routes());
    }

    let control_plane_routes = control_plane_routes.layer(middleware::from_fn_with_state(
        state.clone(),
        rate_limit_middleware,
    ));

    let mut router = health_routes().route("/watch/{id}", get(videos::watch_video));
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
    }

    if let Some(dir) = web_dir {
        if state.config.security.public_expose_admin {
            let admin_dir = dir.join("admin");
            if admin_dir.is_dir() {
                router = router.nest_service("/admin", ServeDir::new(admin_dir));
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
                .nest_service("/admin", ServeDir::new(admin_dir));
        }
    }

    apply_router_layers(router, &state)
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
        }
        AllowOrigin::list(origins)
    };

    CorsLayer::new()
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
        ])
}
