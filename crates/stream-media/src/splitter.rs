//! Pure helpers for GOP-split video-only chunked transcoding and concat stitching.

use std::path::{Path, PathBuf};

use stream_core::{CoreError, CoreResult};

use crate::process::{
    harden_ffmpeg_input_args, harden_user_media_input_args, has_uri_or_ffmpeg_protocol_scheme,
    CONCAT_FORMAT_WHITELIST, FILE_PIPE_PROTOCOL_WHITELIST,
};
use crate::transcoder::{build_video_ladder_args_with_hw_options, VideoTranscodeOptions};
use crate::{AbrPlan, DetectedEncoder};

/// Returns `true` when source `duration_secs` exceeds both `min_duration_secs` and
/// `chunk_secs` (with chunking enabled via `min_duration_secs > 0 && chunk_secs > 0`).
pub fn should_split_transcode(duration_secs: f64, min_duration_secs: u32, chunk_secs: u32) -> bool {
    if min_duration_secs == 0 || chunk_secs == 0 {
        return false;
    }
    if !duration_secs.is_finite() || duration_secs <= 0.0 {
        return false;
    }
    duration_secs > f64::from(min_duration_secs) && duration_secs > f64::from(chunk_secs)
}

/// Returns `true` when source `mean_gop_secs` is safe for splitting at `chunk_secs`.
/// When mean keyframe interval exceeds `2 * chunk_secs`, distributed splitting produces
/// oversized/uneven chunks or single-chunk fallbacks, so single-job transcode is preferred.
pub fn should_split_for_gop_density(mean_gop_secs: f64, chunk_secs: u32) -> bool {
    if !mean_gop_secs.is_finite() || mean_gop_secs <= 0.0 {
        return true;
    }
    mean_gop_secs <= f64::from(chunk_secs.max(1)) * 2.0
}

/// Returns `true` when probed GOP density (`mean_gop_secs`) is safe for splitting at `chunk_secs`.
/// When `mean_gop_secs` is `None` on a video longer than `2 * chunk_secs`, fewer than 2 keyframes
/// were found in the probed window, so it is treated as sparse-GOP and falls back to single-pass.
pub fn should_split_for_probed_gop(
    mean_gop_secs: Option<f64>,
    duration_secs: f64,
    chunk_secs: u32,
) -> bool {
    match mean_gop_secs {
        Some(gop) => should_split_for_gop_density(gop, chunk_secs),
        None => duration_secs.is_finite() && duration_secs <= f64::from(chunk_secs.max(1)) * 2.0,
    }
}

/// Builds the single-pass `ffmpeg` argument list for extracting and encoding `audio.m4a` once.
///
/// Uses `aresample=async=1:first_pts=0` alongside `-avoid_negative_ts make_zero` so non-zero
/// start PTS and VFR sources remain aligned with GOP video chunks.
pub fn build_audio_extract_args(
    input_path: &Path,
    audio_out: &Path,
    audio_kbps: u32,
) -> Vec<String> {
    build_audio_extract_args_with_start_offset(input_path, audio_out, audio_kbps, 0.0)
}

/// Builds the `audio.m4a` extraction command while compensating initial `video_start_time - audio_start_time`
/// (`av_start_offset_secs`) so multi-chunk A/V sync stays locked when source edit lists differ.
pub fn build_audio_extract_args_with_start_offset(
    input_path: &Path,
    audio_out: &Path,
    audio_kbps: u32,
    av_start_offset_secs: f64,
) -> Vec<String> {
    let kbps = audio_kbps.max(32);
    let audio_filter = if av_start_offset_secs.is_finite() && av_start_offset_secs > 0.001 {
        format!(
            "asetpts=PTS-STARTPTS,atrim=start={av_start_offset_secs:.6},asetpts=PTS-STARTPTS,aresample=async=1:first_pts=0"
        )
    } else if av_start_offset_secs.is_finite() && av_start_offset_secs < -0.001 {
        let delay_ms = ((-av_start_offset_secs) * 1000.0).round() as u64;
        format!("adelay={delay_ms}:all=1,aresample=async=1:first_pts=0")
    } else {
        "aresample=async=1:first_pts=0".to_string()
    };
    let mut args = vec![
        "-hide_banner".to_string(),
        "-fflags".to_string(),
        "+genpts".to_string(),
        "-nostats".to_string(),
        "-y".to_string(),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
        "-vn".to_string(),
        "-map".to_string(),
        "0:a:0".to_string(),
        "-af".to_string(),
        audio_filter,
        "-c:a".to_string(),
        "aac".to_string(),
        "-b:a".to_string(),
        format!("{kbps}k"),
        "-ac".to_string(),
        "2".to_string(),
        "-ar".to_string(),
        "48000".to_string(),
        "-avoid_negative_ts".to_string(),
        "make_zero".to_string(),
        "-movflags".to_string(),
        "frag_keyframe+empty_moov+default_base_moof".to_string(),
        audio_out.to_string_lossy().into_owned(),
    ];
    harden_user_media_input_args(&mut args);
    args
}

/// Builds the lossless `-c:v copy` GOP-aligned `ffmpeg -f segment` split command.
///
/// `chunk_pattern` should use the `.mkv` Matroska container (`chunk_%04d.mkv`) so H.264,
/// VP8/VP9, ProRes, MOV, and MKV video streams copy losslessly across containers.
pub fn build_gop_split_args(
    input_path: &Path,
    chunk_pattern: &Path,
    chunk_secs: u32,
) -> Vec<String> {
    build_gop_split_args_with_reset(input_path, chunk_pattern, chunk_secs, true)
}

/// Builds the GOP-aligned split command with explicit `-reset_timestamps` control.
/// Passing `reset_timestamps = false` avoids rewriting per-chunk B-frame DTS/PTS offsets during split.
pub fn build_gop_split_args_with_reset(
    input_path: &Path,
    chunk_pattern: &Path,
    chunk_secs: u32,
    reset_timestamps: bool,
) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
        "-map".to_string(),
        "0:V:0".to_string(),
        "-an".to_string(),
        "-c:v".to_string(),
        "copy".to_string(),
        "-f".to_string(),
        "segment".to_string(),
        "-segment_time".to_string(),
        chunk_secs.max(1).to_string(),
        "-reset_timestamps".to_string(),
        if reset_timestamps { "1" } else { "0" }.to_string(),
        chunk_pattern.to_string_lossy().into_owned(),
    ];
    harden_user_media_input_args(&mut args);
    args
}

/// Builds the video-only (`-an`) ABR filtergraph `ffmpeg` arguments for a single GOP chunk.
pub fn build_chunk_video_args(
    chunk_path: &Path,
    chunk_out_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
) -> Vec<String> {
    build_chunk_video_args_with_options(chunk_path, chunk_out_dir, plan, encoder, "veryfast", 0)
}

/// Builds video-only (`-an`) ABR filtergraph arguments for a GOP chunk with explicit preset and thread cap.
pub fn build_chunk_video_args_with_options(
    chunk_path: &Path,
    chunk_out_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
    preset: &str,
    threads: usize,
) -> Vec<String> {
    build_chunk_video_args_with_hw_options(
        chunk_path,
        chunk_out_dir,
        plan,
        encoder,
        VideoTranscodeOptions {
            preset,
            threads,
            supports_hw_scale: false,
            tonemap_hdr: false,
        },
    )
}

/// Builds video-only (`-an`) ABR filtergraph arguments for a GOP chunk with preset, threads, and hw scale options.
pub fn build_chunk_video_args_with_hw_options(
    chunk_path: &Path,
    chunk_out_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
    options: VideoTranscodeOptions<'_>,
) -> Vec<String> {
    build_video_ladder_args_with_hw_options(
        chunk_path,
        chunk_out_dir,
        plan,
        encoder,
        false,
        true,
        false,
        options,
    )
}

/// Formats an `ffconcat` file list (`file '<path>'`) with safe single-quote escaping.
///
/// Note: `ffmpeg -f concat` resolves relative `file '...'` entries relative to the directory
/// containing the concat list file, NOT the process working directory. Callers should pass
/// paths relative to the concat list file's directory (for example `out_0000/video_720p.mp4`)
/// or canonical absolute paths so relative `output_dir` values work portably.
pub fn build_concat_list_content(chunk_files: &[PathBuf]) -> CoreResult<String> {
    build_concat_list_content_in_dir(None, chunk_files)
}

/// Validates relative chunk paths against `base_dir` (when supplied) so symlinks are detected
/// relative to the concat list directory rather than process CWD, and emits `ffmpeg -f concat`
/// input file content.
pub fn build_concat_list_content_in_dir(
    base_dir: Option<&Path>,
    chunk_files: &[PathBuf],
) -> CoreResult<String> {
    if chunk_files.is_empty() {
        return Err(CoreError::Validation(
            "concat chunk list must not be empty".to_string(),
        ));
    }

    let mut out = String::new();
    for path in chunk_files {
        let raw = path.to_string_lossy();
        if raw.is_empty() {
            return Err(CoreError::Validation(
                "concat chunk path must not be empty".to_string(),
            ));
        }
        if raw.contains('\n') || raw.contains('\r') || raw.contains('\0') {
            return Err(CoreError::Validation(format!(
                "concat chunk path contains unsupported control character: '{}'",
                path.display()
            )));
        }
        if has_uri_or_ffmpeg_protocol_scheme(&raw) {
            return Err(CoreError::Validation(format!(
                "concat chunk path must not contain a URI or protocol scheme: '{}'",
                path.display()
            )));
        }
        if path.is_absolute()
            || raw.starts_with('/')
            || raw.starts_with('\\')
            || path.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::ParentDir
                        | std::path::Component::RootDir
                        | std::path::Component::Prefix(_)
                )
            })
            || raw.split(['/', '\\']).any(|seg| seg == "..")
        {
            return Err(CoreError::Validation(format!(
                "concat chunk path must be a relative path without '..' traversal: '{}'",
                path.display()
            )));
        }
        let mut walk_path = match base_dir {
            Some(dir) => dir.to_path_buf(),
            None => PathBuf::new(),
        };
        for comp in path.components() {
            if let std::path::Component::Normal(seg) = comp {
                walk_path.push(seg);
                if let Ok(meta) = std::fs::symlink_metadata(&walk_path) {
                    if meta.file_type().is_symlink() {
                        return Err(CoreError::Validation(format!(
                            "concat chunk path must not traverse symbolic links: '{}'",
                            walk_path.display()
                        )));
                    }
                }
            }
        }
        let escaped = raw.replace('\'', "'\\''");
        out.push_str(&format!("file '{escaped}'\n"));
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConcatMovflags {
    Faststart,
    DirectCmafFmp4,
}

/// Builds the stream-copy `ffmpeg -f concat` command stitching encoded rung chunks into `output_mp4`
/// with `-movflags +faststart` enabled for standalone MP4 delivery.
pub fn build_concat_args(list_file: &Path, output_mp4: &Path) -> Vec<String> {
    build_concat_args_inner(list_file, output_mp4, ConcatMovflags::Faststart)
}

/// Builds the stream-copy `ffmpeg -f concat` command stitching encoded rung chunks into a single-pass
/// fragmented MP4 (`frag_keyframe+empty_moov+default_base_moof`), placing `moov` before `mdat` without
/// a second-pass `+faststart` rewrite so both Shaka Packager and FFmpeg HLS packagers ingest it directly.
pub fn build_direct_cmaf_concat_args(list_file: &Path, output_mp4: &Path) -> Vec<String> {
    build_concat_args_inner(list_file, output_mp4, ConcatMovflags::DirectCmafFmp4)
}

fn build_concat_args_inner(
    list_file: &Path,
    output_mp4: &Path,
    movflags: ConcatMovflags,
) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-protocol_whitelist".to_string(),
        FILE_PIPE_PROTOCOL_WHITELIST.to_string(),
        "-format_whitelist".to_string(),
        CONCAT_FORMAT_WHITELIST.to_string(),
        "-f".to_string(),
        "concat".to_string(),
        "-safe".to_string(),
        "1".to_string(),
        "-i".to_string(),
        list_file.to_string_lossy().into_owned(),
        "-c".to_string(),
        "copy".to_string(),
        "-movflags".to_string(),
        match movflags {
            ConcatMovflags::Faststart => "+faststart".to_string(),
            ConcatMovflags::DirectCmafFmp4 => {
                "frag_keyframe+empty_moov+default_base_moof".to_string()
            }
        },
        output_mp4.to_string_lossy().into_owned(),
    ];
    harden_ffmpeg_input_args(&mut args);
    args
}

/// Parses the numeric index from a `chunk_XXXX.mkv` filename for deterministic sorting.
pub(crate) fn parse_chunk_index(path: &Path) -> Option<u64> {
    let stem = path.file_stem()?.to_str()?;
    let suffix = stem.strip_prefix("chunk_")?;
    suffix.parse::<u64>().ok()
}

#[cfg(test)]
mod tests {
    use stream_core::built_in_profiles;

    use super::*;
    use crate::PlannedRung;

    fn sample_plan() -> AbrPlan {
        let profiles = built_in_profiles();
        AbrPlan {
            rungs: vec![
                PlannedRung {
                    profile: profiles[2].clone(),
                    target_width: 1280,
                    target_height: 720,
                    gop_frames: 60,
                },
                PlannedRung {
                    profile: profiles[0].clone(),
                    target_width: 640,
                    target_height: 360,
                    gop_frames: 60,
                },
            ],
            target_fps: 30,
            target_fps_rational: None,
            max_fps: None,
            include_audio: true,
            segment_duration_secs: 2,
        }
    }

    #[test]
    fn should_split_transcode_handles_edge_cases_and_boundaries() {
        // Disabled threshold or invalid chunk duration
        assert!(!should_split_transcode(300.0, 0, 20));
        assert!(!should_split_transcode(300.0, 120, 0));

        // Non-finite or non-positive durations
        assert!(!should_split_transcode(f64::NAN, 120, 20));
        assert!(!should_split_transcode(f64::INFINITY, 120, 20));
        assert!(!should_split_transcode(f64::NEG_INFINITY, 120, 20));
        assert!(!should_split_transcode(0.0, 120, 20));
        assert!(!should_split_transcode(-5.0, 120, 20));

        // Boundary equality stays single-pass
        assert!(!should_split_transcode(120.0, 120, 20));
        assert!(!should_split_transcode(20.0, 10, 20));

        // Strictly greater than both threshold and chunk size enables splitting
        assert!(should_split_transcode(120.1, 120, 20));
        assert!(should_split_transcode(6.0, 3, 2));
    }

    #[test]
    fn concat_list_content_escapes_single_quotes_and_rejects_empty_or_control_chars() {
        let err = build_concat_list_content(&[]).unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));

        for bad in [
            "",
            "/tmp/bad\nchunk.mp4",
            "/tmp/bad\rchunk.mp4",
            "/tmp/bad\0chunk.mp4",
            "/abs/chunk.mp4",
            "../escape.mp4",
            "out_0000/../escape.mp4",
        ] {
            let bad_paths = vec![PathBuf::from(bad)];
            assert!(
                matches!(
                    build_concat_list_content(&bad_paths),
                    Err(CoreError::Validation(_))
                ),
                "expected rejection for path {bad:?}"
            );
        }

        #[cfg(unix)]
        {
            let dir = tempfile::tempdir().unwrap();
            let real_file = dir.path().join("real.mp4");
            std::fs::write(&real_file, b"ok").unwrap();
            let link_file = dir.path().join("link.mp4");
            std::os::unix::fs::symlink(&real_file, &link_file).unwrap();
            assert!(matches!(
                build_concat_list_content(&[link_file]),
                Err(CoreError::Validation(_))
            ));
        }

        let files = vec![
            PathBuf::from("out_0000/user's video_720p.mp4"),
            PathBuf::from("out_0001/video_720p.mp4"),
        ];
        let content = build_concat_list_content(&files).unwrap();
        assert_eq!(
            content,
            "file 'out_0000/user'\\''s video_720p.mp4'\nfile 'out_0001/video_720p.mp4'\n"
        );
    }

    #[test]
    fn splitter_arg_builders_emit_expected_ffmpeg_flags_and_clamps() {
        let audio = build_audio_extract_args(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/out/audio.m4a"),
            128,
        )
        .join(" ");
        assert!(audio.contains("-vn"));
        assert!(audio.contains("-af aresample=async=1:first_pts=0"));
        assert!(audio.contains(
            "-map 0:a:0 -af aresample=async=1:first_pts=0 -c:a aac -b:a 128k -ac 2 -ar 48000"
        ));
        assert!(audio.contains("-avoid_negative_ts make_zero"));
        assert!(audio.contains("/tmp/out/audio.m4a"));

        let audio_clamped = build_audio_extract_args(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/out/audio.m4a"),
            16,
        )
        .join(" ");
        assert!(audio_clamped.contains("-b:a 32k"));

        let split = build_gop_split_args(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/chunks/chunk_%04d.mkv"),
            20,
        )
        .join(" ");
        assert!(split
            .contains("-map 0:V:0 -an -c:v copy -f segment -segment_time 20 -reset_timestamps 1"));
        assert!(split.contains("/tmp/chunks/chunk_%04d.mkv"));

        let split_clamped = build_gop_split_args(
            Path::new("./rel/in.mp4"),
            Path::new("./rel/chunks/chunk_%04d.mkv"),
            0,
        )
        .join(" ");
        assert!(split_clamped.contains("-segment_time 1"));

        let plan = sample_plan();
        let chunk_vid = build_chunk_video_args(
            Path::new("/tmp/chunks/chunk_0000.mkv"),
            Path::new("/tmp/chunks/out_0000"),
            &plan,
            DetectedEncoder::Libx264,
        )
        .join(" ");
        assert!(chunk_vid.contains("-an"));
        assert!(chunk_vid.contains("-filter_complex"));
        assert!(chunk_vid.contains("setpts=PTS-STARTPTS"));
        assert!(chunk_vid.contains("-flags +cgop"));
        assert!(chunk_vid.contains("/tmp/chunks/out_0000/video_720p.mp4"));
        assert!(chunk_vid.contains("/tmp/chunks/out_0000/video_360p.mp4"));
        assert!(!chunk_vid.contains("audio.m4a"));

        let concat = build_concat_args(
            Path::new("/tmp/chunks/concat_720p.txt"),
            Path::new("/tmp/out/video_720p.mp4"),
        )
        .join(" ");
        assert!(concat.contains("-f concat -safe 1 -i /tmp/chunks/concat_720p.txt -c copy -movflags +faststart /tmp/out/video_720p.mp4"));
    }

    #[test]
    fn parse_chunk_index_sorts_numerically_past_four_digits() {
        let mut paths = vec![
            PathBuf::from("/tmp/chunk_10000.mkv"),
            PathBuf::from("/tmp/chunk_0002.mkv"),
            PathBuf::from("/tmp/chunk_0000.mkv"),
            PathBuf::from("/tmp/chunk_0001.mkv"),
        ];
        paths.sort_by_key(|p| (parse_chunk_index(p).unwrap_or(u64::MAX), p.clone()));
        assert_eq!(
            paths,
            vec![
                PathBuf::from("/tmp/chunk_0000.mkv"),
                PathBuf::from("/tmp/chunk_0001.mkv"),
                PathBuf::from("/tmp/chunk_0002.mkv"),
                PathBuf::from("/tmp/chunk_10000.mkv"),
            ]
        );
    }

    #[test]
    fn audio_extract_and_gop_split_compensate_initial_av_offset_and_preserve_pts() {
        let trim_audio = build_audio_extract_args_with_start_offset(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/out/audio.m4a"),
            128,
            0.042,
        )
        .join(" ");
        assert!(trim_audio.contains("asetpts=PTS-STARTPTS,atrim=start=0.042000,asetpts=PTS-STARTPTS,aresample=async=1:first_pts=0"));

        let delay_audio = build_audio_extract_args_with_start_offset(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/out/audio.m4a"),
            128,
            -0.050,
        )
        .join(" ");
        assert!(delay_audio.contains("adelay=50:all=1,aresample=async=1:first_pts=0"));

        let split_preserve = build_gop_split_args_with_reset(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/chunks/chunk_%04d.mkv"),
            20,
            false,
        )
        .join(" ");
        assert!(split_preserve.contains("-reset_timestamps 0"));
    }

    #[test]
    fn keyframe_sparsity_falls_back_to_single_job() {
        assert!(should_split_for_gop_density(4.0, 20));
        assert!(should_split_for_gop_density(40.0, 20));
        assert!(!should_split_for_gop_density(45.0, 20));
        assert!(!should_split_for_probed_gop(None, 120.0, 20));
        assert!(should_split_for_probed_gop(None, 30.0, 20));
        assert!(!should_split_for_probed_gop(Some(45.0), 120.0, 20));
        assert!(should_split_for_probed_gop(Some(4.0), 120.0, 20));
    }

    #[cfg(unix)]
    #[test]
    fn concat_list_rejects_intermediate_directory_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let outside_file = outside.path().join("chunk_0000.mkv");
        std::fs::write(&outside_file, b"ok").unwrap();
        let sub_link = dir.path().join("linked_dir");
        std::os::unix::fs::symlink(outside.path(), &sub_link).unwrap();

        let err = build_concat_list_content_in_dir(
            Some(dir.path()),
            &[PathBuf::from("linked_dir/chunk_0000.mkv")],
        )
        .unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));
    }
}
