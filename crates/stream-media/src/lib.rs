//! Media inspection (`ffprobe`), hardware encoder detection, and ABR ladder planning for `stream-media`.

pub mod hw;
pub mod planner;
pub mod probe;
pub mod transcoder;

pub use hw::{detect_capabilities, select_encoder, DetectedEncoder, MediaCapabilities};
pub use planner::{AbrLadderPlanner, AbrPlan, PlannedRung};
pub use probe::FfprobeInspector;
pub use transcoder::{
    build_ffmpeg_args, build_thumbnail_args, parse_progress_line, FfmpegTranscoder,
};
