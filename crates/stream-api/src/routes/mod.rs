//! HTTP route registration for `/healthz`, `/v1/videos`, and `/v1/uploads`.

pub mod health;
pub mod uploads;
pub mod videos;

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, options};
use axum::Router;

use crate::AppState;

/// Builds the base API router containing `/healthz`, `/v1/videos*`, and `/v1/uploads*`.
///
/// Stream delivery routes (`/streams/*`) and middleware layers are merged on top by `build_router`.
pub fn base_api_router(state: AppState) -> Router {
    let upload_routes = Router::new()
        .route(
            "/v1/uploads/{upload_id}",
            options(uploads::tus_options)
                .head(uploads::head_upload)
                .patch(uploads::patch_upload)
                .put(uploads::put_upload),
        )
        .layer(DefaultBodyLimit::disable());

    Router::new()
        .route("/healthz", get(health::healthz))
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
        .merge(upload_routes)
        .with_state(state)
}
