//! Core domain models, configuration, error types, and port traits for the video streaming service.

pub mod config;
pub mod domain;
pub mod error;
pub mod keys;
pub mod manifest;
pub mod ports;

pub use config::*;
pub use domain::*;
pub use error::{CoreError, CoreResult};
pub use keys::*;
pub use manifest::*;
pub use ports::*;
