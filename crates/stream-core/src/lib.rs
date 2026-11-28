//! Core domain models, configuration, error types, and port traits for the video streaming service.

pub mod domain;
pub mod error;
pub mod keys;

pub use domain::*;
pub use error::{CoreError, CoreResult};
pub use keys::*;
