//! Pure helpers for GOP-split video-only chunked transcoding and concat stitching.

use std::path::{Path, PathBuf};

use stream_core::{CoreError, CoreResult};

use crate::transcoder::build_video_ladder_args;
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

/// Builds the single-pass `ffmpeg` argument list for extracting and encoding `audio.m4a` once.
pub fn build_audio_extract_args(
    input_path: &Path,
    audio_out: &Path,
    audio_kbps: u32,
) -> Vec<String> {
    let kbps = audio_kbps.max(32);
    vec![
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
        audio_out.to_string_lossy().into_owned(),
    ]
}

/// Builds the lossless `-c:v copy` GOP-aligned `ffmpeg -f segment` split command.
pub fn build_gop_split_args(
    input_path: &Path,
    chunk_pattern: &Path,
    chunk_secs: u32,
) -> Vec<String> {
    vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
        "-map".to_string(),
        "0:v:0".to_string(),
        "-an".to_string(),
        "-c:v".to_string(),
        "copy".to_string(),
        "-f".to_string(),
        "segment".to_string(),
        "-segment_time".to_string(),
        chunk_secs.max(1).to_string(),
        "-reset_timestamps".to_string(),
        "1".to_string(),
        chunk_pattern.to_string_lossy().into_owned(),
    ]
}

/// Builds the video-only (`-an`) ABR filtergraph `ffmpeg` arguments for a single GOP chunk.
pub fn build_chunk_video_args(
    chunk_path: &Path,
    chunk_out_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
) -> Vec<String> {
    build_video_ladder_args(chunk_path, chunk_out_dir, plan, encoder, false, true, false)
}

/// Formats an `ffconcat` file list (`file '<path>'`) with safe single-quote escaping.
pub fn build_concat_list_content(chunk_files: &[PathBuf]) -> CoreResult<String> {
    if chunk_files.is_empty() {
        return Err(CoreError::Validation(
            "concat chunk list must not be empty".to_string(),
        ));
    }

    let mut out = String::new();
    for path in chunk_files {
        let raw = path.to_string_lossy();
        if raw.contains('\n') || raw.contains('\r') || raw.contains('\0') {
            return Err(CoreError::Validation(format!(
                "concat chunk path contains unsupported control character: '{}'",
                path.display()
            )));
        }
        let escaped = raw.replace('\'', "'\\''");
        out.push_str(&format!("file '{escaped}'\n"));
    }
    Ok(out)
}

/// Builds the stream-copy `ffmpeg -f concat` command stitching encoded rung chunks into `output_mp4`.
pub fn build_concat_args(list_file: &Path, output_mp4: &Path) -> Vec<String> {
    vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-f".to_string(),
        "concat".to_string(),
        "-safe".to_string(),
        "0".to_string(),
        "-i".to_string(),
        list_file.to_string_lossy().into_owned(),
        "-c".to_string(),
        "copy".to_string(),
        "-movflags".to_string(),
        "+faststart".to_string(),
        output_mp4.to_string_lossy().into_owned(),
    ]
}

/// Parses the numeric index from a `chunk_XXXX.mp4` filename for deterministic sorting.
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
    fn concat_list_content_escapes_single_quotes_and_rejects_empty_or_newlines() {
        let err = build_concat_list_content(&[]).unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));

        let bad_newline = vec![PathBuf::from("/tmp/bad\nchunk.mp4")];
        assert!(matches!(
            build_concat_list_content(&bad_newline),
            Err(CoreError::Validation(_))
        ));

        let files = vec![
            PathBuf::from("/tmp/user's video/out_0000/video_720p.mp4"),
            PathBuf::from("/tmp/normal/out_0001/video_720p.mp4"),
        ];
        let content = build_concat_list_content(&files).unwrap();
        assert_eq!(
            content,
            "file '/tmp/user'\\''s video/out_0000/video_720p.mp4'\nfile '/tmp/normal/out_0001/video_720p.mp4'\n"
        );
    }

    #[test]
    fn splitter_arg_builders_emit_expected_ffmpeg_flags() {
        let audio = build_audio_extract_args(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/out/audio.m4a"),
            128,
        )
        .join(" ");
        assert!(audio.contains("-vn"));
        assert!(audio.contains("-map 0:a:0 -c:a aac -b:a 128k -ac 2 -ar 48000"));
        assert!(audio.contains("/tmp/out/audio.m4a"));

        let split = build_gop_split_args(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/chunks/chunk_%04d.mp4"),
            20,
        )
        .join(" ");
        assert!(split.contains("-an -c:v copy -f segment -segment_time 20 -reset_timestamps 1"));
        assert!(split.contains("/tmp/chunks/chunk_%04d.mp4"));

        let plan = sample_plan();
        let chunk_vid = build_chunk_video_args(
            Path::new("/tmp/chunks/chunk_0000.mp4"),
            Path::new("/tmp/chunks/out_0000"),
            &plan,
            DetectedEncoder::Libx264,
        )
        .join(" ");
        assert!(chunk_vid.contains("-an"));
        assert!(chunk_vid.contains("-filter_complex"));
        assert!(chunk_vid.contains("-flags +cgop"));
        assert!(chunk_vid.contains("/tmp/chunks/out_0000/video_720p.mp4"));
        assert!(chunk_vid.contains("/tmp/chunks/out_0000/video_360p.mp4"));
        assert!(!chunk_vid.contains("audio.m4a"));

        let concat = build_concat_args(
            Path::new("/tmp/chunks/concat_720p.txt"),
            Path::new("/tmp/out/video_720p.mp4"),
        )
        .join(" ");
        assert!(concat.contains("-f concat -safe 0 -i /tmp/chunks/concat_720p.txt -c copy -movflags +faststart /tmp/out/video_720p.mp4"));
    }

    #[test]
    fn parse_chunk_index_sorts_numerically_past_four_digits() {
        let mut paths = vec![
            PathBuf::from("/tmp/chunk_10000.mp4"),
            PathBuf::from("/tmp/chunk_0002.mp4"),
            PathBuf::from("/tmp/chunk_0000.mp4"),
            PathBuf::from("/tmp/chunk_0001.mp4"),
        ];
        paths.sort_by_key(|p| (parse_chunk_index(p).unwrap_or(u64::MAX), p.clone()));
        assert_eq!(
            paths,
            vec![
                PathBuf::from("/tmp/chunk_0000.mp4"),
                PathBuf::from("/tmp/chunk_0001.mp4"),
                PathBuf::from("/tmp/chunk_0002.mp4"),
                PathBuf::from("/tmp/chunk_10000.mp4"),
            ]
        );
    }
}
