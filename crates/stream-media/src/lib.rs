//! Media inspection (`ffprobe`) and hardware encoder capability detection for `stream-media`.

pub mod hw;
pub mod probe;

pub use hw::{detect_capabilities, select_encoder, DetectedEncoder, MediaCapabilities};
pub use probe::FfprobeInspector;
