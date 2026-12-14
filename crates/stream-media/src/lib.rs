//! Media inspection (`ffprobe`), hardware encoder detection, and ABR ladder planning for `stream-media`.

pub mod hw;
pub mod packager;
pub mod planner;
pub mod probe;
pub mod process;
pub mod splitter;
pub mod transcoder;

pub use hw::{
    build_encoder_probe_args, build_hw_scale_probe_args, cuda_device_index, detect_capabilities,
    has_filter, has_hwaccel, hw_scale_filter_name, hwaccel_name, probe_encoder_usable,
    select_encoder, supports_hw_scale_from_filters, supports_hw_scale_from_probes, DetectedEncoder,
    MediaCapabilities, DEFAULT_CUDA_DEVICE_INDEX, DEFAULT_VAAPI_DEVICE,
};
pub use packager::{
    build_ffmpeg_packager_args, build_ffmpeg_packager_args_for_layout,
    build_ffmpeg_packager_args_for_manifest_mode, build_ffmpeg_packager_args_with_encryption,
    build_hls_master_playlist, build_hls_master_playlist_with_profile_levels,
    build_hls_master_playlist_with_profiles, build_shaka_args, build_shaka_args_for_layout,
    h264_codec_tag, h264_codec_tag_for_profile, h264_codec_tag_for_profile_and_level,
    normalize_shaka_mpd_base_urls, select_packager, AutoPackager, FfmpegHlsFallbackPackager,
    ShakaPackager,
};
pub use planner::{
    can_remux_compatible_rung, can_remux_compatible_rung_with_constraints, AbrLadderPlanner,
    AbrPlan, PlannedRung, RemuxConstraints,
};
pub use probe::{FfprobeInspector, SourceStreamTiming};
pub use process::{
    harden_ffmpeg_input_args, harden_user_media_input_args, run_sandboxed_command,
    validate_existing_media_input_path, validate_local_media_input_path, SandboxedOutput,
    StdoutLineCallback, SubprocessLimits, CONCAT_FORMAT_WHITELIST, USER_MEDIA_FORMAT_WHITELIST,
};
pub use splitter::{
    build_audio_extract_args, build_audio_extract_args_with_start_offset, build_chunk_video_args,
    build_chunk_video_args_with_hw_options, build_chunk_video_args_with_options, build_concat_args,
    build_concat_list_content, build_concat_list_content_in_dir, build_direct_cmaf_concat_args,
    build_gop_split_args, build_gop_split_args_with_reset, should_split_for_gop_density,
    should_split_for_probed_gop, should_split_transcode,
};
pub use transcoder::{
    build_ffmpeg_args, build_ffmpeg_args_with_hw_options, build_ffmpeg_args_with_options,
    build_remux_copy_args, build_storyboard_args, build_storyboard_vtt, build_thumbnail_args,
    build_video_ladder_args, build_video_ladder_args_with_hw_options, collect_sorted_chunks_with,
    collect_valid_chunks_parallel, collect_valid_chunks_parallel_with, compute_storyboard_plan,
    concat_rungs_parallel_with, is_10bit_or_hdr_pix_fmt, is_zero_copy_hw_compatible,
    map_nvenc_preset, map_qsv_preset, max_fps_exceeds_cap, parse_progress_line,
    resolve_effective_preset, resolve_per_chunk_threads, FfmpegTranscoder, StoryboardPlan,
    VideoTranscodeOptions,
};
