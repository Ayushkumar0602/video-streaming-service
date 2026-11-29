//! Video metadata CRUD and active deletion/cancellation handlers.

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Redirect;
use axum::Json;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use stream_core::{
    CoreError, ManifestMode, Rendition, SourceType, StorageKeys, VideoAsset, VideoStatus,
};

use crate::error::ApiError;
use crate::state::auth_context_from_headers;
use crate::AppState;

const DEFAULT_LIST_LIMIT: u32 = 50;
const MAX_LIST_LIMIT: u32 = 200;

/// Pagination query parameters for `GET /v1/videos`.
#[derive(Debug, Default, Deserialize)]
pub struct ListVideosQuery {
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

/// Paginated response payload for `GET /v1/videos`.
#[derive(Debug, Serialize)]
pub struct ListVideosResponse {
    pub videos: Vec<VideoResponse>,
}

/// API representation of a video asset, stream delivery URLs, and optional renditions.
#[derive(Debug, Clone, Serialize)]
pub struct VideoResponse {
    pub id: String,
    pub tenant_id: Option<String>,
    pub title: Option<String>,
    pub original_filename: Option<String>,
    pub source_type: SourceType,
    pub manifest_mode: ManifestMode,
    pub status: VideoStatus,
    pub progress_pct: u8,
    pub has_dash: bool,
    pub duration_secs: Option<f64>,
    pub source_width: Option<u32>,
    pub source_height: Option<u32>,
    pub hls_url: String,
    pub dash_url: Option<String>,
    pub poster_url: Option<String>,
    pub storyboard_vtt_url: Option<String>,
    pub watch_url: String,
    pub direct_hls_url: Option<String>,
    pub direct_dash_url: Option<String>,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub renditions: Option<Vec<Rendition>>,
}

impl VideoResponse {
    fn from_asset(
        state: &AppState,
        video: VideoAsset,
        renditions: Option<Vec<Rendition>>,
    ) -> Result<Self, ApiError> {
        let hls_key = StorageKeys::cmaf_master_hls(&video.id)?;
        let direct_hls_url = state.storage.public_url(&hls_key);

        let (dash_url, direct_dash_url) = if video.has_dash {
            let dash_key = StorageKeys::cmaf_manifest_dash(&video.id)?;
            (
                Some(format!("/streams/{}/manifest.mpd", video.id)),
                state.storage.public_url(&dash_key),
            )
        } else {
            (None, None)
        };

        let poster_url = video
            .poster_key
            .as_ref()
            .map(|_| format!("/streams/{}/poster.jpg", video.id));

        let storyboard_vtt_url = video
            .storyboard_key
            .as_ref()
            .map(|_| format!("/streams/{}/storyboard.vtt", video.id));

        let hls_url = format!("/streams/{}/master.m3u8", video.id);
        let watch_url = format!("/watch/{}", video.id);

        Ok(Self {
            id: video.id,
            tenant_id: video.tenant_id,
            title: video.title,
            original_filename: video.original_filename,
            source_type: video.source_type,
            manifest_mode: video.manifest_mode,
            status: video.status,
            progress_pct: video.progress_pct,
            has_dash: video.has_dash,
            duration_secs: video.duration_secs,
            source_width: video.source_width,
            source_height: video.source_height,
            hls_url,
            dash_url,
            poster_url,
            storyboard_vtt_url,
            watch_url,
            direct_hls_url,
            direct_dash_url,
            error_message: video.error_message,
            created_at: video.created_at,
            updated_at: video.updated_at,
            renditions,
        })
    }
}

/// `GET /v1/videos` lists non-deleted videos ordered newest-first with pagination.
pub async fn list_videos(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ListVideosQuery>,
) -> Result<Json<ListVideosResponse>, ApiError> {
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    let limit = query
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);
    let offset = query.offset.unwrap_or(0);

    let assets = state.metadata.list_videos(limit, offset).await?;
    let mut videos = Vec::with_capacity(assets.len());
    for asset in assets {
        if asset.status == VideoStatus::Deleted {
            continue;
        }
        videos.push(VideoResponse::from_asset(&state, asset, None)?);
    }

    Ok(Json(ListVideosResponse { videos }))
}

/// `GET /v1/videos/{id}` returns full metadata, delivery URLs, and renditions for a video.
pub async fn get_video(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
) -> Result<Json<VideoResponse>, ApiError> {
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    StorageKeys::video_root(&id)?;
    let asset = state.metadata.get_video(&id).await?;
    if asset.status == VideoStatus::Deleted {
        return Err(ApiError(CoreError::NotFound(format!("video '{id}'"))));
    }

    let renditions = state.metadata.get_renditions(&id).await?;
    Ok(Json(VideoResponse::from_asset(
        &state,
        asset,
        Some(renditions),
    )?))
}

/// `DELETE /v1/videos/{id}` cancels active work, marks the video deleted, and purges storage.
pub async fn delete_video(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    let root_prefix = StorageKeys::video_root(&id)?;
    let asset = state.metadata.get_video(&id).await?;
    if asset.status == VideoStatus::Deleted {
        return Err(ApiError(CoreError::NotFound(format!("video '{id}'"))));
    }

    state.cancellations.cancel(&id);
    state
        .metadata
        .transition_video_status(&id, VideoStatus::Deleted, None, None)
        .await?;
    state.ready_cache.invalidate(&id);
    state.manifest_cache.invalidate_video(&id);
    state.storage.delete_prefix(&root_prefix).await?;
    if let Some(session) = state.metadata.get_upload_by_video(&id).await? {
        let upload_prefix = StorageKeys::upload_prefix(&session.id)?;
        state.storage.delete_prefix(&upload_prefix).await?;
    }
    state.ready_cache.invalidate(&id);
    state.manifest_cache.invalidate_video(&id);

    Ok(StatusCode::NO_CONTENT)
}

/// `GET /watch/{id}` validates the video ID and redirects to the web player deep link.
pub async fn watch_video(AxumPath(id): AxumPath<String>) -> Result<Redirect, ApiError> {
    StorageKeys::video_root(&id)?;
    Ok(Redirect::temporary(&format!("/?video={id}")))
}
