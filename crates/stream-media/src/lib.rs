//! Media inspection (`ffprobe`), hardware encoder detection, and ABR ladder planning for `stream-media`.

pub mod hw;
pub mod planner;
pub mod probe;

pub use hw::{detect_capabilities, select_encoder, DetectedEncoder, MediaCapabilities};
pub use planner::{AbrLadderPlanner, AbrPlan, PlannedRung};
pub use probe::FfprobeInspector;
