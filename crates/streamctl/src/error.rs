//! Typed CLI error definitions and deterministic exit-code mapping.

use thiserror::Error;

/// Exit code returned when drift is detected with `--exit-code`.
pub const EXIT_CODE_DIFF_DRIFT: i32 = 2;

/// Convenience result alias for `streamctl` operations.
pub type CliResult<T> = Result<T, CliError>;

/// Errors produced by `streamctl` config, HTTP client, manifest loader, or command handlers.
#[derive(Debug, Error)]
pub enum CliError {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("authentication failed: {0}")]
    Auth(String),

    #[error("control-plane API error (HTTP {status}): {message}")]
    Api { status: u16, message: String },

    #[error("network error: {0}")]
    Network(String),

    #[error("validation error: {0}")]
    Validation(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("drift detected between desired manifests and live cluster state")]
    DiffDrift,
}

impl CliError {
    /// Returns the deterministic process exit code for this error.
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::DiffDrift => EXIT_CODE_DIFF_DRIFT,
            _ => 1,
        }
    }
}
