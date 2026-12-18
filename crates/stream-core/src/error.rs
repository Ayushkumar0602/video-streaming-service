//! Typed domain and infrastructure-boundary errors for `stream-core`.

use thiserror::Error;

/// Typed error returned across all `stream-core` domain operations and port traits.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CoreError {
    /// Requested resource was not found.
    #[error("not found: {0}")]
    NotFound(String),
    /// Lifecycle state transition is not permitted.
    #[error("invalid state transition from {from} to {to}")]
    InvalidState { from: String, to: String },
    /// Input or configuration failed validation.
    #[error("validation error: {0}")]
    Validation(String),
    /// Operation conflicted with current resource state or uniqueness constraint.
    #[error("conflict: {0}")]
    Conflict(String),
    /// Caller lacks valid authentication or authorization for the operation.
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    /// Caller is authenticated but lacks permission to perform the operation.
    #[error("forbidden: {0}")]
    Forbidden(String),
    /// Request payload or upload exceeds configured size limits.
    #[error("payload too large: {0}")]
    PayloadTooLarge(String),
    /// Per-tenant admission, storage, concurrency, or media quota exceeded.
    #[error("quota exceeded: {0}")]
    QuotaExceeded(String),
    /// Object/file storage backend failure.
    #[error("storage error: {0}")]
    Storage(String),
    /// Metadata or queue database failure.
    #[error("database error: {0}")]
    Database(String),
    /// Media probing, transcoding, or packaging failure.
    #[error("media processing error: {0}")]
    Media(String),
    /// Downstream external integration failure (e.g., webhook delivery).
    #[error("external service error: {0}")]
    External(String),
    /// Request or stream read timed out due to inactivity.
    #[error("request timeout: {0}")]
    Timeout(String),
    /// Operation was cancelled via cooperative cancellation token.
    #[error("operation cancelled")]
    Cancelled,
    /// Operation or storage/metadata capability is unsupported on this backend.
    #[error("unsupported: {0}")]
    Unsupported(String),
    /// Caller exceeded request or concurrency rate limits.
    #[error("rate limited: {0}")]
    RateLimited(String),
    /// Unexpected internal invariant failure.
    #[error("internal error: {0}")]
    Internal(String),
}

impl CoreError {
    /// Returns a stable, snake_case machine-readable error code for API responses and logs.
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not_found",
            Self::InvalidState { .. } => "invalid_state",
            Self::Validation(_) => "validation",
            Self::Conflict(_) => "conflict",
            Self::Unauthorized(_) => "unauthorized",
            Self::Forbidden(_) => "forbidden",
            Self::PayloadTooLarge(_) => "payload_too_large",
            Self::QuotaExceeded(_) => "quota_exceeded",
            Self::Storage(_) => "storage",
            Self::Database(_) => "database",
            Self::Media(_) => "media",
            Self::External(_) => "external",
            Self::Timeout(_) => "request_timeout",
            Self::Cancelled => "cancelled",
            Self::Unsupported(_) => "unsupported",
            Self::RateLimited(_) => "rate_limited",
            Self::Internal(_) => "internal",
        }
    }

    /// Returns true if this database error carries a retryable SQLSTATE or transient pool/IO marker.
    pub fn is_transient_db_error(&self) -> bool {
        match self {
            Self::Database(msg) => {
                let lower = msg.to_ascii_lowercase();
                lower.contains("[sqlstate:40p01]")
                    || lower.contains("[sqlstate:40001]")
                    || lower.contains("[sqlstate:55p03]")
                    || lower.contains("[sqlstate:57p01]")
                    || lower.contains("[sqlstate:08006]")
                    || lower.contains("[sqlstate:08003]")
                    || lower.contains("[sqlstate:pool_timeout]")
                    || lower.contains("[sqlstate:io]")
                    || lower.contains("deadlock detected")
                    || lower.contains("40p01")
                    || lower.contains("40001")
                    || lower.contains("could not serialize access")
                    || lower.contains("lock timeout")
                    || lower.contains("canceling statement due to lock timeout")
                    || lower.contains("pool timed out")
                    || lower.contains("connection closed")
            }
            _ => false,
        }
    }
}

/// Convenience result alias using [`CoreError`].
pub type CoreResult<T> = Result<T, CoreError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_error_exposes_machine_codes() {
        let err = CoreError::NotFound("video_123".into());
        assert_eq!(err.code(), "not_found");
        let state_err = CoreError::InvalidState {
            from: "ready".into(),
            to: "uploading".into(),
        };
        assert_eq!(state_err.code(), "invalid_state");
    }

    #[test]
    fn core_error_all_variants_have_expected_codes_and_display() {
        let cases = [
            (CoreError::NotFound("x".into()), "not_found"),
            (
                CoreError::InvalidState {
                    from: "a".into(),
                    to: "b".into(),
                },
                "invalid_state",
            ),
            (CoreError::Validation("bad".into()), "validation"),
            (CoreError::Conflict("dup".into()), "conflict"),
            (CoreError::Unauthorized("denied".into()), "unauthorized"),
            (CoreError::Forbidden("forbidden".into()), "forbidden"),
            (
                CoreError::PayloadTooLarge("too big".into()),
                "payload_too_large",
            ),
            (
                CoreError::QuotaExceeded("storage limit".into()),
                "quota_exceeded",
            ),
            (CoreError::Storage("io".into()), "storage"),
            (CoreError::Database("sql".into()), "database"),
            (CoreError::Media("ffmpeg".into()), "media"),
            (CoreError::External("hook".into()), "external"),
            (CoreError::Timeout("idle".into()), "request_timeout"),
            (CoreError::Cancelled, "cancelled"),
            (CoreError::Unsupported("not impl".into()), "unsupported"),
            (CoreError::RateLimited("slow down".into()), "rate_limited"),
            (CoreError::Internal("oops".into()), "internal"),
        ];

        for (err, expected_code) in cases {
            assert_eq!(err.code(), expected_code);
            assert!(!err.to_string().is_empty());
        }
    }
}
