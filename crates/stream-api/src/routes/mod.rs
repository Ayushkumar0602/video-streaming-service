//! HTTP route registration for control-plane `/v1/*`, `/admin/*`, health probes,
//! and composed single-node `/streams/*` playback delivery.

pub mod admin_ops;
pub mod auth_admin;
pub mod blueprints;
pub mod health;
pub mod internal_workers;
pub mod manifest;
pub mod storage;
pub mod uploads;
pub mod videos;

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::DefaultBodyLimit;
use axum::http::{Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect, Response as AxumResponse};
use axum::routing::{any, get, options, post};
use axum::Router;
use stream_http_core::{apply_http_layers, http_metrics_middleware, public_metrics_exposed};
use tower_http::services::ServeDir;

pub use stream_http_core::{
    is_https_request, is_trusted_proxy_ip, redact_uri_for_logs, CompressTextAndManifests,
};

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

fn control_plane_base_router(state: AppState) -> Router {
    let expose_admin = state.config.security.public_expose_admin;
    let metrics = Arc::clone(&state.metrics);

    let upload_stream_route = Router::new()
        .route(
            "/v1/uploads/{upload_id}",
            options(uploads::tus_options)
                .head(uploads::head_upload)
                .patch(uploads::patch_upload)
                .put(uploads::put_upload),
        )
        .layer(DefaultBodyLimit::disable());

    let mut control_plane_routes = Router::new()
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
        .merge(upload_stream_route)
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
        );

    if expose_admin {
        control_plane_routes = control_plane_routes.merge(admin_control_plane_routes());
    }

    let control_plane_routes = control_plane_routes.layer(middleware::from_fn_with_state(
        state.clone(),
        rate_limit_middleware,
    ));

    let mut throttled_health = Router::new()
        .route("/healthz", get(health::healthz))
        .route("/healthz/ready", get(health::healthz_ready));
    if public_metrics_exposed(&state.config) {
        throttled_health = throttled_health.route("/metrics", get(health::metrics));
    }
    let throttled_health = throttled_health.layer(middleware::from_fn_with_state(
        state.clone(),
        rate_limit_middleware,
    ));
    let mut router = Router::new()
        .route("/healthz/live", get(health::healthz_live))
        .merge(throttled_health);
    if expose_admin {
        router = router.route(
            "/v1/diagnostics/logs",
            get(health::diagnostics_logs).layer(middleware::from_fn_with_state(
                state.clone(),
                rate_limit_middleware,
            )),
        );
    }

    let worker_routes = internal_workers::routes().layer(middleware::from_fn_with_state(
        state.clone(),
        rate_limit_middleware,
    ));

    if expose_internal_workers(&state.config) {
        router = router.merge(worker_routes);
    }

    router
        .merge(control_plane_routes)
        .layer(middleware::from_fn_with_state(
            metrics,
            http_metrics_middleware,
        ))
        .with_state(state)
}

/// Builds the base API router containing `/healthz`, `/v1/videos*`, `/v1/uploads*`,
/// playback API sub-routes (`/watch/{id}`, `/v1/videos/{id}/abr-config`),
/// and (when `security.public_expose_admin = true`) admin control-plane routes.
///
/// Stream delivery routes (`/streams/*`) and middleware layers are merged on top by `build_router`.
pub fn base_api_router(state: AppState) -> Router {
    let playback_api = stream_playback_api::playback_api_routes(state.to_playback_state());
    control_plane_base_router(state).merge(playback_api)
}

fn attach_admin_hide_and_web_dir(
    mut router: Router,
    state: &AppState,
    web_dir: Option<PathBuf>,
) -> Router {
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
        if !expose_internal_workers(&state.config) {
            router = router
                .route("/v1/internal/workers", any(not_found_handler))
                .route("/v1/internal/workers/", any(not_found_handler))
                .route("/v1/internal/workers/{*path}", any(not_found_handler));
        }
        if !public_metrics_exposed(&state.config) {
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

    apply_http_layers(router, state.http_middleware_state())
}

/// Builds the full public HTTP router combining control-plane API routes, `/streams/*` playback
/// delivery routes, CORS and tracing middleware, and optional static web UI serving.
pub fn build_router(state: AppState, web_dir: Option<PathBuf>) -> Router {
    let stream_routes = stream_playback_api::playback_stream_routes(state.to_playback_state());
    let router = base_api_router(state.clone()).merge(stream_routes);
    attach_admin_hide_and_web_dir(router, &state, web_dir)
}

/// Builds the dedicated control-plane HTTP router serving `/v1/videos*`, `/v1/uploads*`,
/// `/v1/internal/workers/*`, optional admin/storage/manifest routes, and Studio/Admin static assets
/// (with zero `/streams/*`, `/watch/*`, or `/v1/videos/{id}/abr-config` playback delivery routes).
pub fn build_control_plane_router(state: AppState, web_dir: Option<PathBuf>) -> Router {
    let router = control_plane_base_router(state.clone());
    attach_admin_hide_and_web_dir(router, &state, web_dir)
}

/// Determines whether `/v1/internal/workers/*` routes are exposed on the public control-plane
/// listener. Disabled whenever `public_expose_admin = false` in hardened or dual-listener mode.
fn expose_internal_workers(cfg: &stream_core::AppConfig) -> bool {
    cfg.security.public_expose_admin
        || (!cfg.security.hardened && cfg.security.admin_listen_addr.is_none())
}

/// Builds the dedicated admin control-plane HTTP router serving health probes, metrics,
/// diagnostics logs, storage/audit/manifest/admin-ops endpoints, and optional `/admin` static UI.
pub fn build_admin_router(state: AppState, web_dir: Option<PathBuf>) -> Router {
    let metrics = Arc::clone(&state.metrics);
    let middleware_state = state.http_middleware_state();
    let rate_limited_admin = admin_control_plane_routes()
        .route("/v1/diagnostics/logs", get(health::diagnostics_logs))
        .merge(internal_workers::routes())
        .layer(middleware::from_fn_with_state(
            state.clone(),
            rate_limit_middleware,
        ));

    let mut router = health_routes()
        .merge(rate_limited_admin)
        .layer(middleware::from_fn_with_state(
            metrics,
            http_metrics_middleware,
        ))
        .with_state(state);

    if let Some(dir) = web_dir {
        let admin_dir = dir.join("admin");
        if admin_dir.is_dir() {
            router = router
                .route("/", get(|| async { Redirect::temporary("/admin/") }))
                .nest_service("/admin", ServeDir::new(admin_dir))
                .layer(middleware::from_fn(redirect_bare_admin_middleware));
        }
    }

    apply_http_layers(router, middleware_state)
}

async fn redirect_bare_admin_middleware(req: Request<Body>, next: Next) -> AxumResponse {
    if req.uri().path() == "/admin" && matches!(*req.method(), Method::GET | Method::HEAD) {
        return Redirect::permanent("/admin/").into_response();
    }
    next.run(req).await
}
