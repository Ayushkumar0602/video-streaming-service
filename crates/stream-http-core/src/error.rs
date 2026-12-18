//! HTTP error mapping from [`CoreError`] to structured JSON error responses.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;
use stream_core::CoreError;

/// API error wrapper mapping [`CoreError`] variants to HTTP status codes and JSON payloads.
#[derive(Debug)]
pub struct ApiError(pub CoreError);

#[derive(Debug, Serialize)]
pub(crate) struct ErrorBody {
    pub error: &'static str,
    pub message: String,
}

impl From<CoreError> for ApiError {
    fn from(err: CoreError) -> Self {
        Self(err)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            CoreError::NotFound(_) => StatusCode::NOT_FOUND,
            CoreError::Validation(_) => StatusCode::BAD_REQUEST,
            CoreError::Conflict(_) | CoreError::InvalidState { .. } => StatusCode::CONFLICT,
            CoreError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            CoreError::Forbidden(_) => StatusCode::FORBIDDEN,
            CoreError::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            CoreError::QuotaExceeded(_) | CoreError::RateLimited(_) => {
                StatusCode::TOO_MANY_REQUESTS
            }
            CoreError::Unsupported(_) => StatusCode::NOT_IMPLEMENTED,
            CoreError::Timeout(_) => StatusCode::REQUEST_TIMEOUT,
            CoreError::Storage(_)
            | CoreError::Database(_)
            | CoreError::Media(_)
            | CoreError::External(_)
            | CoreError::Internal(_)
            | CoreError::Cancelled => StatusCode::INTERNAL_SERVER_ERROR,
        };

        let public_msg = match &self.0 {
            CoreError::Storage(_)
            | CoreError::Database(_)
            | CoreError::Media(_)
            | CoreError::External(_)
            | CoreError::Internal(_)
            | CoreError::Cancelled => {
                tracing::error!(code = self.0.code(), error = %self.0, "internal API error");
                match &self.0 {
                    CoreError::Storage(_) => "internal storage error".to_string(),
                    CoreError::Database(_) => "internal database error".to_string(),
                    CoreError::Media(_) => "internal media processing error".to_string(),
                    CoreError::External(_) => "internal upstream service error".to_string(),
                    CoreError::Internal(_) => "internal server error".to_string(),
                    CoreError::Cancelled => "request cancelled".to_string(),
                    _ => unreachable!(),
                }
            }
            _ => self.0.to_string(),
        };

        json_error_response(status, self.0.code(), public_msg)
    }
}

/// Builds a structured JSON error response with the given HTTP status, error code, and message.
pub fn json_error_response(
    status: StatusCode,
    code: &'static str,
    message: impl Into<String>,
) -> Response {
    (
        status,
        Json(ErrorBody {
            error: code,
            message: message.into(),
        }),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_maps_distinct_from_validation_400() {
        let validation_resp = ApiError(CoreError::Validation("bad field".into())).into_response();
        assert_eq!(validation_resp.status(), StatusCode::BAD_REQUEST);

        let unsupported_resp =
            ApiError(CoreError::Unsupported("multipart not available".into())).into_response();
        assert_eq!(unsupported_resp.status(), StatusCode::NOT_IMPLEMENTED);

        let rate_limited_resp =
            ApiError(CoreError::RateLimited("too fast".into())).into_response();
        assert_eq!(rate_limited_resp.status(), StatusCode::TOO_MANY_REQUESTS);

        let internal_resp = ApiError(CoreError::Internal("secret detail".into())).into_response();
        assert_eq!(internal_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
