//! Video metadata CRUD and active deletion/cancellation handlers.

use axum::extract::{ConnectInfo, Extension, Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use stream_core::{
    enforce_tenant_isolation, new_id, ClusterEvent, CoreError, DeletionJobRecord,
    DeletionJobStatus, ManifestMode, Rendition, SourceType, StorageKeys, TenantScope, VideoAsset,
    VideoCursor, VideoStatus,
};

use crate::auth::PlaybackTokenSigner;
use crate::error::ApiError;
use crate::state::{
    authorize_request, record_control_audit_event, require_write_access, AuditRecordInput,
};
use crate::AppState;

const DEFAULT_LIST_LIMIT: u32 = 50;
const MAX_LIST_LIMIT: u32 = 200;

/// Pagination query parameters for `GET /v1/videos`.
#[derive(Debug, Default, Deserialize)]
pub struct ListVideosQuery {
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    pub cursor: Option<String>,
    pub tenant_id: Option<String>,
}

/// Paginated response payload for `GET /v1/videos`.
#[derive(Debug, Serialize)]
pub struct ListVideosResponse {
    pub videos: Vec<VideoResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// API representation of a video asset, stream delivery URLs, and optional renditions.
#[derive(Debug, Clone, Serialize)]
pub struct VideoResponse {
    pub id: String,
    pub tenant_id: Option<String>,
    pub title: Option<String>,
    pub original_filename: Option<String>,
    pub source_type: SourceType,
    pub storage_location: String,
    pub manifest_mode: ManifestMode,
    pub status: VideoStatus,
    pub progress_pct: u8,
    pub stage_detail: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub playback_token: Option<String>,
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
        playback_signer: Option<&PlaybackTokenSigner>,
        direct_segment_uris: bool,
    ) -> Result<Self, ApiError> {
        let allow_public = state.effective_allow_public_streams();
        let resolved_storage = if allow_public && direct_segment_uris {
            state
                .storage_resolver
                .resolve_for_tenant(&video.storage_location, video.tenant_id.as_deref())
                .ok()
        } else {
            None
        };
        let hls_key = StorageKeys::cmaf_master_hls(&video.id)?;
        let direct_hls_url = resolved_storage
            .as_ref()
            .and_then(|storage| storage.public_url(&hls_key));

        let (dash_url, direct_dash_url) = if video.has_dash {
            let dash_key = StorageKeys::cmaf_manifest_dash(&video.id)?;
            (
                Some(format!("/streams/{}/manifest.mpd", video.id)),
                resolved_storage
                    .as_ref()
                    .and_then(|storage| storage.public_url(&dash_key)),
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
        let playback_token = if !state.effective_allow_public_streams() {
            playback_signer.and_then(|signer| signer.sign(&video.id, None).ok())
        } else {
            None
        };

        Ok(Self {
            id: video.id,
            tenant_id: video.tenant_id,
            title: video.title,
            original_filename: video.original_filename,
            source_type: video.source_type,
            storage_location: if video.storage_location.trim().is_empty() {
                "local".to_string()
            } else {
                video.storage_location
            },
            manifest_mode: video.manifest_mode,
            status: video.status,
            progress_pct: video.progress_pct,
            stage_detail: video.stage_detail,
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
            playback_token,
            error_message: video.error_message,
            created_at: video.created_at,
            updated_at: video.updated_at,
            renditions,
        })
    }
}

/// `GET /v1/videos` lists non-deleted videos ordered newest-first with keyset or offset pagination.
pub async fn list_videos(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListVideosQuery>,
) -> Result<Json<ListVideosResponse>, ApiError> {
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;

    let requested_tenant = query
        .tenant_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let tenant_filter: Option<&str> = if !state.auth.is_enforced() || scope.is_admin() {
        requested_tenant.or(scope.tenant_id.as_deref())
    } else {
        let Some(tid) = scope.tenant_id.as_deref() else {
            return Err(ApiError(CoreError::Forbidden(
                "caller lacks tenant_id or admin role".into(),
            )));
        };
        Some(tid)
    };

    let limit = query
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);
    let offset = query.offset.unwrap_or(0);
    let cursor = query
        .cursor
        .as_deref()
        .map(decode_video_cursor)
        .transpose()?;

    let fetch_limit = limit.saturating_add(1);
    let mut assets = state
        .metadata
        .list_videos_scoped(tenant_filter, cursor.as_ref(), fetch_limit, offset)
        .await?;

    let has_more = assets.len() > limit as usize;
    if has_more {
        assets.truncate(limit as usize);
    }

    let next_cursor = if has_more {
        assets.last().map(encode_video_cursor)
    } else {
        None
    };

    let playback_signer = if !state.effective_allow_public_streams() {
        state.effective_playback_signer().await
    } else {
        None
    };

    let direct_segment_uris = state
        .runtime_policy
        .get()
        .await
        .abr_player
        .direct_segment_uris;
    let mut videos = Vec::with_capacity(assets.len());
    for asset in assets {
        if matches!(asset.status, VideoStatus::Deleted | VideoStatus::Deleting) {
            continue;
        }
        videos.push(VideoResponse::from_asset(
            &state,
            asset,
            None,
            playback_signer.as_ref(),
            direct_segment_uris,
        )?);
    }

    Ok(Json(ListVideosResponse {
        videos,
        next_cursor,
    }))
}

/// `GET /v1/videos/{id}` returns full metadata, delivery URLs, and renditions for a video.
pub async fn get_video(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<VideoResponse>, ApiError> {
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;

    StorageKeys::video_root(&id)?;
    let asset = state.metadata.get_video(&id).await?;
    if matches!(asset.status, VideoStatus::Deleted | VideoStatus::Deleting) {
        return Err(ApiError(CoreError::NotFound(format!("video '{id}'"))));
    }
    enforce_tenant_isolation(
        state.auth.is_enforced(),
        &scope,
        asset.tenant_id.as_deref(),
        &format!("video '{id}'"),
    )?;

    let renditions = state.metadata.get_renditions(&id).await?;
    let playback_signer = if !state.effective_allow_public_streams() {
        state.effective_playback_signer().await
    } else {
        None
    };
    let direct_segment_uris = state
        .runtime_policy
        .get()
        .await
        .abr_player
        .direct_segment_uris;
    Ok(Json(VideoResponse::from_asset(
        &state,
        asset,
        Some(renditions),
        playback_signer.as_ref(),
        direct_segment_uris,
    )?))
}

/// `POST /v1/videos/{id}/playback-session` validates caller access and emits a scoped
/// `HttpOnly` signed playback cookie (`stream_pb`) for `/streams/{id}`.
pub async fn issue_playback_cookie(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    uri: Uri,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    connect_info: Option<Extension<ConnectInfo<std::net::SocketAddr>>>,
) -> Result<Response, ApiError> {
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;

    StorageKeys::video_root(&id)?;
    if id.bytes().any(|b| matches!(b, b';' | b',' | b'"' | b'\'')) {
        return Err(ApiError(CoreError::Validation(format!(
            "video_id contains invalid cookie path characters: '{id}'"
        ))));
    }

    let asset = state.metadata.get_video(&id).await?;
    if matches!(asset.status, VideoStatus::Deleted | VideoStatus::Deleting) {
        return Err(ApiError(CoreError::NotFound(format!("video '{id}'"))));
    }
    enforce_tenant_isolation(
        state.auth.is_enforced(),
        &scope,
        asset.tenant_id.as_deref(),
        &format!("video '{id}'"),
    )?;

    let runtime_policy = if let Ok(Some(persisted)) = state.metadata.get_runtime_policy().await {
        state.runtime_policy.set(persisted.clone()).await;
        persisted
    } else {
        state.runtime_policy.get().await
    };
    let cookie_enabled = runtime_policy.abr_player.cookie_enabled;

    let Some(signer) = state.effective_playback_signer().await else {
        if state.effective_allow_public_streams() {
            if !cookie_enabled {
                return Ok((
                    StatusCode::OK,
                    [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
                    Json(serde_json::json!({
                        "cookie_enabled": false,
                        "playback_token": serde_json::Value::Null,
                    })),
                )
                    .into_response());
            }
            return Ok((
                StatusCode::NO_CONTENT,
                [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
            )
                .into_response());
        }
        return Err(ApiError(CoreError::External(
            "playback token signing is not configured".into(),
        )));
    };

    let token = signer.sign(&id, None)?;
    let ttl = signer.ttl_secs();
    if !cookie_enabled {
        return Ok((
            StatusCode::OK,
            [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
            Json(serde_json::json!({
                "cookie_enabled": false,
                "playback_token": token,
                "expires_in_secs": ttl,
            })),
        )
            .into_response());
    }
    let peer_addr = connect_info.map(|Extension(ConnectInfo(addr))| addr);
    let secure_suffix = if should_set_secure_playback_cookie(&state, &headers, &uri, peer_addr) {
        "; Secure"
    } else {
        ""
    };
    let cookie_str = format!(
        "stream_pb={token}; Path=/streams/{id}; HttpOnly; SameSite=Lax; Max-Age={ttl}{secure_suffix}"
    );
    let cookie_header = HeaderValue::from_str(&cookie_str).map_err(|err| {
        ApiError(CoreError::Validation(format!(
            "invalid playback cookie header: {err}"
        )))
    })?;

    Ok((
        StatusCode::NO_CONTENT,
        [
            (header::SET_COOKIE, cookie_header),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ],
    )
        .into_response())
}

fn extract_host_without_port(raw_host: &str) -> Option<String> {
    let trimmed = raw_host.trim();
    if trimmed.is_empty() {
        return None;
    }
    let synthetic = format!("http://{trimmed}");
    reqwest::Url::parse(&synthetic)
        .ok()
        .and_then(|u| u.host_str().map(ToOwned::to_owned))
}

fn should_set_secure_playback_cookie(
    state: &AppState,
    headers: &HeaderMap,
    uri: &Uri,
    peer_addr: Option<std::net::SocketAddr>,
) -> bool {
    let trust_proxy = super::is_trusted_proxy_ip(peer_addr, &state.config.server.trusted_proxies);
    if !super::is_https_request(headers, uri, trust_proxy) {
        return false;
    }

    let header_host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .and_then(extract_host_without_port);
    let uri_host = uri.host().map(ToOwned::to_owned);
    let origin_url = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| reqwest::Url::parse(raw.trim()).ok());
    let origin_host = origin_url
        .as_ref()
        .and_then(|u| u.host_str().map(ToOwned::to_owned));

    if let Some(ref origin) = origin_url {
        if origin.scheme().eq_ignore_ascii_case("http") {
            return false;
        }
    }

    if let Some(h) = header_host.as_deref().or(uri_host.as_deref()) {
        if stream_core::is_loopback_host(h) {
            return false;
        }
        if origin_host
            .as_deref()
            .is_some_and(stream_core::is_loopback_host)
        {
            return false;
        }
        return true;
    }

    if let Some(h) = origin_host.as_deref() {
        return !stream_core::is_loopback_host(h);
    }

    !stream_core::is_loopback_host(&state.config.server.host)
}

/// `DELETE /v1/videos/{id}` cancels active work, marks the video deleted, and purges storage.
pub async fn delete_video(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<StatusCode, ApiError> {
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_write_access(&state, &scope, "delete video")?;

    let _ = StorageKeys::video_root(&id)?;
    let asset = state.metadata.get_video(&id).await?;
    if matches!(asset.status, VideoStatus::Deleted | VideoStatus::Deleting) {
        return Err(ApiError(CoreError::NotFound(format!("video '{id}'"))));
    }
    enforce_tenant_isolation(
        state.auth.is_enforced(),
        &scope,
        asset.tenant_id.as_deref(),
        &format!("video '{id}'"),
    )?;

    state.cancellations.cancel(&id);
    let session = state.metadata.get_upload_by_video(&id).await?;
    let multipart_upload_id = if let Some(ref s) = session {
        state
            .metadata
            .get_upload_resumption_meta(&s.id)
            .await?
            .and_then(|m| m.multipart_upload_id)
    } else {
        None
    };
    if let (Some(ref sess), Some(ref mp_id)) = (&session, &multipart_upload_id) {
        if let Ok(storage) = state
            .storage_resolver
            .resolve_for_tenant(&asset.storage_location, asset.tenant_id.as_deref())
        {
            if let Err(err) = storage
                .abort_multipart_upload_by_key(&sess.target_key, mp_id)
                .await
            {
                tracing::debug!(
                    video_id = %id,
                    upload_id = %sess.id,
                    multipart_upload_id = %mp_id,
                    error = %err,
                    "immediate best-effort multipart abort on delete deferred to deletion reaper"
                );
            }
        }
    }
    let now = Utc::now();
    state
        .metadata
        .enqueue_video_deletion(&DeletionJobRecord {
            id: new_id(),
            video_id: id.clone(),
            tenant_id: asset.tenant_id.clone(),
            storage_location: asset.storage_location.clone(),
            upload_id: session.as_ref().map(|s| s.id.clone()),
            multipart_upload_id,
            status: DeletionJobStatus::Pending,
            attempts: 0,
            next_retry_at: now,
            last_error: None,
            reclaimed_bytes: 0,
            created_at: now,
            updated_at: now,
        })
        .await?;
    state.ready_cache.invalidate(&id);
    state.manifest_cache.invalidate_video(&id);
    let _ = state
        .control_bus
        .publish(ClusterEvent::VideoCancelled {
            video_id: id.clone(),
        })
        .await;
    let _ = state
        .control_bus
        .publish(ClusterEvent::VideoInvalidated {
            video_id: id.clone(),
        })
        .await;
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "video.delete",
            target_type: "video",
            target_id: Some(&id),
            outcome: "ok",
            metadata: serde_json::json!({
                "storage_location": asset.storage_location,
            }),
        },
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

pub use stream_playback_api::watch_video;

fn encode_video_cursor(asset: &VideoAsset) -> String {
    let cursor = VideoCursor {
        created_at: asset.created_at,
        id: asset.id.clone(),
    };
    let json = serde_json::to_vec(&cursor).unwrap_or_default();
    URL_SAFE_NO_PAD.encode(json)
}

fn decode_video_cursor(raw: &str) -> Result<VideoCursor, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ApiError(CoreError::Validation(
            "invalid pagination cursor".into(),
        )));
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(trimmed)
        .map_err(|_| ApiError(CoreError::Validation("invalid pagination cursor".into())))?;
    let cursor: VideoCursor = serde_json::from_slice(&bytes)
        .map_err(|_| ApiError(CoreError::Validation("invalid pagination cursor".into())))?;
    if cursor.id.trim().is_empty() {
        return Err(ApiError(CoreError::Validation(
            "invalid pagination cursor".into(),
        )));
    }
    Ok(cursor)
}
