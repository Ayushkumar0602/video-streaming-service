//! Resumable `tus` v1.0.0 upload and direct `PUT` streaming upload handlers.

mod create;
mod finalize;
mod multipart;
mod tus;

use serde::{Deserialize, Serialize};
use stream_core::PresignedUploadTarget;

pub use create::{create_video, put_upload, tus_options};
pub use multipart::{
    complete_upload, presign_upload_parts, report_upload_progress, PresignUploadPartsRequest,
    PresignUploadPartsResponse, ReportUploadProgressRequest, ReportUploadProgressResponse,
};
pub use tus::{head_upload, patch_upload};
pub(crate) use tus::{bounded_body_reader, map_stream_read_err, parse_optional_u64_header};

pub(super) const TUS_VERSION: &str = "1.0.0";
pub(super) const TUS_EXTENSIONS: &str = "creation";
pub(super) const TUS_PATCH_CONTENT_TYPE: &str = "application/offset+octet-stream";
pub(super) const DEFAULT_JOB_MAX_ATTEMPTS: u32 = 3;
pub(super) const MAX_TITLE_LEN: usize = 256;
pub(super) const MAX_FILENAME_LEN: usize = 256;
pub(super) const MAX_WEBHOOK_URL_LEN: usize = 2048;
pub(super) const MAX_UPLOAD_METADATA_HEADER_BYTES: usize = 4096;
pub(super) const MAX_UPLOAD_METADATA_PAIRS: usize = 16;
pub(super) const MIN_CHUNK_DEADLINE_SECS: u64 = 600;

#[derive(Debug, Default, Deserialize)]
pub(super) struct CreateVideoRequest {
    pub(super) title: Option<String>,
    pub(super) filename: Option<String>,
    pub(super) webhook_url: Option<String>,
    pub(super) upload_strategy: Option<String>,
    pub(super) storage_target: Option<String>,
    #[serde(default)]
    pub(super) size_bytes: Option<u64>,
    #[serde(default)]
    pub(super) upload_fingerprint: Option<String>,
    #[serde(default)]
    pub(super) content_type: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UploadStrategyKind {
    Tus,
    Presigned,
    MultipartPresigned,
}

impl UploadStrategyKind {
    pub(super) fn as_str(&self) -> &'static str {
        match self {
            Self::Tus => "tus",
            Self::Presigned => "presigned",
            Self::MultipartPresigned => "multipart_presigned",
        }
    }
}

#[derive(Debug, Serialize)]
pub(super) struct CreateVideoResponse {
    pub(super) video_id: String,
    pub(super) upload_id: String,
    pub(super) storage_location: String,
    pub(super) upload_url: String,
    pub(super) upload_method: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) presigned_put: Option<PresignedUploadTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) complete_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) resumed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) upload_offset: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) multipart_upload_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) parts_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) uploaded_parts: Vec<u32>,
}

#[derive(Debug, Serialize)]
pub(super) struct PutUploadResponse {
    pub(super) video_id: String,
    pub(super) status: &'static str,
}

