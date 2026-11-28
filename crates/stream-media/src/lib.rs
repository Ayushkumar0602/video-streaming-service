//! Media inspection (`ffprobe`), hardware encoder detection, and ABR ladder planning for `stream-media`.

pub mod hw;
pub mod packager;
pub mod planner;
pub mod probe;
pub mod transcoder;

pub use hw::{
    build_encoder_probe_args, detect_capabilities, probe_encoder_usable, select_encoder,
    DetectedEncoder, MediaCapabilities, DEFAULT_VAAPI_DEVICE,
};
pub use packager::{
    build_ffmpeg_packager_args, build_ffmpeg_packager_args_for_layout, build_hls_master_playlist,
    build_shaka_args, build_shaka_args_for_layout, normalize_shaka_mpd_base_urls, select_packager,
    AutoPackager, FfmpegHlsFallbackPackager, ShakaPackager,
};
pub use planner::{AbrLadderPlanner, AbrPlan, PlannedRung};
pub use probe::FfprobeInspector;
pub use transcoder::{
    build_ffmpeg_args, build_storyboard_args, build_storyboard_vtt, build_thumbnail_args,
    compute_storyboard_plan, parse_progress_line, FfmpegTranscoder, StoryboardPlan,
};
