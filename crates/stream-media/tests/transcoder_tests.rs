use std::path::Path;
use std::sync::{Arc, Mutex};

use stream_core::{
    built_in_profiles, AccelMode, AudioCodec, Codec, CoreError, MediaInspector, MediaProbe,
    ProgressSink, TranscodeEngine, TranscodeRequest,
};
use stream_media::{
    build_ffmpeg_args, build_storyboard_args, build_storyboard_vtt, build_thumbnail_args,
    compute_storyboard_plan, parse_progress_line, AbrPlan, DetectedEncoder, FfmpegTranscoder,
    FfprobeInspector, PlannedRung, StoryboardPlan,
};
use tokio_util::sync::CancellationToken;

fn test_plan_two_rungs_no_audio() -> AbrPlan {
    let profiles = built_in_profiles();
    AbrPlan {
        rungs: vec![
            PlannedRung {
                profile: profiles[2].clone(), // 720p
                target_width: 1280,
                target_height: 720,
                gop_frames: 60,
            },
            PlannedRung {
                profile: profiles[0].clone(), // 360p
                target_width: 640,
                target_height: 360,
                gop_frames: 60,
            },
        ],
        target_fps: 30,
        target_fps_rational: None,
        max_fps: None,
        include_audio: false,
        segment_duration_secs: 6,
    }
}

fn test_plan_single_rung_with_audio() -> AbrPlan {
    let profiles = built_in_profiles();
    AbrPlan {
        rungs: vec![PlannedRung {
            profile: profiles[0].clone(), // 360p
            target_width: 640,
            target_height: 360,
            gop_frames: 48,
        }],
        target_fps: 24,
        target_fps_rational: None,
        max_fps: None,
        include_audio: true,
        segment_duration_secs: 6,
    }
}

#[test]
fn ffmpeg_args_enforce_single_decode_cfr_gop_and_omit_audio_when_absent() {
    let plan = test_plan_two_rungs_no_audio();
    let args = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Libx264,
    );
    let joined = args.join(" ");
    assert!(joined.contains("-filter_complex"));
    assert!(joined.contains("[0:V:0]setpts=PTS-STARTPTS,format=yuv420p,split=2[v0_in][v1_in]"));
    assert!(joined.contains("[v0_in]scale=1280:720:flags=lanczos[v0]"));
    assert!(joined.contains("[v1_in]scale=640:360:flags=lanczos[v1]"));
    assert!(joined.contains("-sc_threshold 0"));
    assert!(joined.contains("-fps_mode cfr"));
    assert!(joined.contains("-r 30"));
    assert!(joined.contains("-g 60"));
    assert!(joined.contains("-keyint_min 60"));
    assert!(joined.contains("-flags +cgop"));
    assert!(joined.contains("-pix_fmt yuv420p"));
    assert!(joined.contains("-movflags +faststart"));
    assert!(joined.contains("-fflags +genpts"));
    assert!(joined.contains("-avoid_negative_ts make_zero"));
    assert!(joined.contains("-progress pipe:1"));
    assert!(joined.contains("-nostats"));
    assert!(joined.contains("-metadata:s:v rotate="));
    assert!(joined.contains("/tmp/work/video_720p.mp4"));
    assert!(joined.contains("/tmp/work/video_360p.mp4"));
    assert!(!joined.contains("-c:a"));
    assert!(!joined.contains("audio.m4a"));
}

#[test]
fn ffmpeg_args_handle_single_rung_without_split_and_emit_audio_when_present() {
    let plan = test_plan_single_rung_with_audio();
    let args = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Libx264,
    );
    let joined = args.join(" ");
    assert!(!joined.contains("split="));
    assert!(joined
        .contains("[0:V:0]setpts=PTS-STARTPTS,format=yuv420p,scale=640:360:flags=lanczos[v0]"));
    assert!(joined.contains("-map [v0]"));
    assert!(joined.contains("-map 0:a:0 -c:a aac -b:a 128k -ac 2 -ar 48000"));
    assert!(joined.contains("/tmp/work/audio.m4a"));
}

#[test]
fn ffmpeg_args_map_hardware_encoders_with_expected_rate_control() {
    let plan = test_plan_single_rung_with_audio();

    let vt = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::VideoToolbox,
    )
    .join(" ");
    assert!(
        vt.contains("-c:v h264_videotoolbox -b:v 640k -maxrate 800k -bufsize 1600k -allow_sw 1")
    );

    let nvenc = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Nvenc,
    )
    .join(" ");
    assert!(nvenc
        .contains("-c:v h264_nvenc -preset p2 -cq 24 -maxrate 800k -bufsize 1600k -rc vbr -b:v 0 -spatial-aq 1 -no-scenecut 1 -forced-idr 1"));

    let x264 = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Libx264,
    )
    .join(" ");
    assert!(x264.contains("-c:v libx264 -preset veryfast -crf 24 -maxrate 800k -bufsize 1600k"));

    let vaapi_single = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Vaapi,
    )
    .join(" ");
    assert!(vaapi_single.contains("-vaapi_device /dev/dri/renderD128 -i /tmp/in.mp4"));
    assert!(vaapi_single
        .contains("[0:V:0]setpts=PTS-STARTPTS,format=yuv420p,scale=640:360:flags=lanczos,format=nv12,hwupload[v0]"));
    assert!(vaapi_single
        .contains("-c:v h264_vaapi -rc_mode VBR -b:v 600k -maxrate 800k -bufsize 1600k"));
    assert!(!vaapi_single.contains("-qp "));
    assert!(!vaapi_single.contains("-pix_fmt yuv420p"));

    let two_rung_plan = test_plan_two_rungs_no_audio();
    let vaapi_multi = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &two_rung_plan,
        DetectedEncoder::Vaapi,
    )
    .join(" ");
    assert!(vaapi_multi.contains("-vaapi_device /dev/dri/renderD128 -i /tmp/in.mp4"));
    assert!(vaapi_multi.contains("[v0_in]scale=1280:720:flags=lanczos,format=nv12,hwupload[v0]"));
    assert!(vaapi_multi.contains("[v1_in]scale=640:360:flags=lanczos,format=nv12,hwupload[v1]"));
}

#[test]
fn thumbnail_args_seek_to_ten_percent_and_emit_single_jpeg() {
    let args = build_thumbnail_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work/poster.jpg"),
        42.0,
    );
    let joined = args.join(" ");
    assert!(joined.contains("-ss 4.200"));
    assert!(joined.contains("-i /tmp/in.mp4"));
    assert!(joined.contains("-frames:v 1"));
    assert!(joined.contains("-q:v 3"));
    assert!(joined.contains("/tmp/work/poster.jpg"));

    let zero_args = build_thumbnail_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work/poster.jpg"),
        0.0,
    );
    assert!(zero_args.join(" ").contains("-ss 0.000"));
}

#[test]
fn progress_parser_computes_percentage_from_out_time_us() {
    assert_eq!(parse_progress_line("out_time_us=5000000", 10.0), Some(50));
    assert_eq!(parse_progress_line("out_time_us=0", 10.0), Some(0));
    assert_eq!(parse_progress_line("out_time_us=15000000", 10.0), Some(100));
    assert_eq!(parse_progress_line("out_time_us=N/A", 10.0), None);
    assert_eq!(parse_progress_line("out_time_ms=5000000", 10.0), None);
    assert_eq!(parse_progress_line("progress=continue", 10.0), None);
    assert_eq!(parse_progress_line("progress=end", 10.0), Some(100));
    assert_eq!(parse_progress_line("out_time_us=5000000", 0.0), None);
}

#[test]
fn storyboard_plan_handles_edge_durations_and_caps_grid() {
    assert_eq!(compute_storyboard_plan(0.2), None);
    assert_eq!(compute_storyboard_plan(0.0), None);
    assert_eq!(compute_storyboard_plan(-3.0), None);
    assert_eq!(compute_storyboard_plan(f64::NAN), None);
    assert_eq!(compute_storyboard_plan(f64::INFINITY), None);

    let short = compute_storyboard_plan(4.5).expect("4.5s should produce a plan");
    assert_eq!(
        short,
        StoryboardPlan {
            interval_secs: 1,
            count: 5,
            cols: 5,
            rows: 1,
            thumb_width: 160,
            thumb_height: 90,
        }
    );

    let ten_min = compute_storyboard_plan(600.0).expect("600s should produce a plan");
    assert_eq!(
        ten_min,
        StoryboardPlan {
            interval_secs: 10,
            count: 60,
            cols: 10,
            rows: 6,
            thumb_width: 160,
            thumb_height: 90,
        }
    );

    let hour = compute_storyboard_plan(3600.0).expect("3600s should clamp cleanly");
    assert_eq!(
        hour,
        StoryboardPlan {
            interval_secs: 10,
            count: 100,
            cols: 10,
            rows: 10,
            thumb_width: 160,
            thumb_height: 90,
        }
    );
}

#[test]
fn storyboard_args_and_vtt_build_valid_filter_and_clamped_cues() {
    let plan = compute_storyboard_plan(4.5).unwrap();
    let args = build_storyboard_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work/sprite.jpg"),
        &plan,
    )
    .join(" ");
    assert!(args.contains("-i /tmp/in.mp4"));
    assert!(args.contains("-vf fps=1/1,scale=160:90:force_original_aspect_ratio=decrease,pad=160:90:(ow-iw)/2:(oh-ih)/2,tile=5x1"));
    assert!(args.contains("-frames:v 1"));
    assert!(args.contains("-q:v 5"));
    assert!(args.contains("/tmp/work/sprite.jpg"));

    let vtt = build_storyboard_vtt(&plan, 4.5, "sprite.jpg");
    assert!(vtt.starts_with("WEBVTT\n"));
    assert!(vtt.contains("00:00:00.000 --> 00:00:01.000\nsprite.jpg#xywh=0,0,160,90\n"));
    assert!(vtt.contains("00:00:03.000 --> 00:00:04.000\nsprite.jpg#xywh=480,0,160,90\n"));
    assert!(vtt.contains("00:00:04.000 --> 00:00:04.500\nsprite.jpg#xywh=640,0,160,90\n"));
    assert!(!vtt.contains("00:00:05.000"));
}

#[tokio::test]
async fn transcoder_returns_cancelled_when_token_pre_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let req = TranscodeRequest {
        video_id: "vid_cancel".to_string(),
        input_path: dir.path().join("missing.mp4"),
        output_dir: dir.path().join("out"),
        probe: MediaProbe {
            width: 640,
            height: 360,
            rotation_deg: 0,
            display_width: 640,
            display_height: 360,
            fps: 30.0,
            duration_secs: 4.0,
            has_audio: false,
            video_codec: "h264".to_string(),
            audio_codec: None,
            pix_fmt: None,
        },
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 6,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };

    let cancel = CancellationToken::new();
    cancel.cancel();

    let progress: ProgressSink = Arc::new(|_| {});
    let err = FfmpegTranscoder::new()
        .transcode(req, progress, cancel)
        .await
        .unwrap_err();
    assert_eq!(err, CoreError::Cancelled);
}

#[tokio::test]
async fn transcoder_reports_media_error_with_stderr_for_missing_input() {
    let dir = tempfile::tempdir().unwrap();
    let req = TranscodeRequest {
        video_id: "vid_missing".to_string(),
        input_path: dir.path().join("does_not_exist.mp4"),
        output_dir: dir.path().join("out"),
        probe: MediaProbe {
            width: 640,
            height: 360,
            rotation_deg: 0,
            display_width: 640,
            display_height: 360,
            fps: 30.0,
            duration_secs: 4.0,
            has_audio: false,
            video_codec: "h264".to_string(),
            audio_codec: None,
            pix_fmt: None,
        },
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 6,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };

    let progress: ProgressSink = Arc::new(|_| {});
    let err = FfmpegTranscoder::new()
        .transcode(req, progress, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Media(msg) if !msg.is_empty()));
}

#[tokio::test]
#[ignore = "requires ffmpeg/ffprobe installed locally"]
async fn live_ffmpeg_transcodes_testsrc_and_supports_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source.mp4");
    let work_dir = dir.path().join("work");

    let gen = tokio::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=4:size=1280x720:rate=30",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=4",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-shortest",
        ])
        .arg(&source_path)
        .output()
        .await
        .unwrap();
    assert!(
        gen.status.success(),
        "failed to generate fixture: {}",
        String::from_utf8_lossy(&gen.stderr)
    );

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&source_path).await.unwrap();

    let recorded_progress = Arc::new(Mutex::new(Vec::<u8>::new()));
    let recorded_clone = Arc::clone(&recorded_progress);
    let sink: ProgressSink = Arc::new(move |pct| {
        recorded_clone.lock().unwrap().push(pct);
    });

    let req = TranscodeRequest {
        video_id: "vid_live".to_string(),
        input_path: source_path.clone(),
        output_dir: work_dir.clone(),
        probe: probe.clone(),
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 6,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };

    let artifacts = FfmpegTranscoder::new()
        .transcode(req, sink, CancellationToken::new())
        .await
        .unwrap();

    let names: Vec<_> = artifacts
        .tracks
        .iter()
        .map(|t| t.profile_name.as_str())
        .collect();
    assert_eq!(names, vec!["720p", "480p", "360p"]);

    for track in &artifacts.tracks {
        assert_eq!(track.codec, Codec::H264);
        assert_eq!(track.audio_codec, Some(AudioCodec::Aac));
        assert_eq!(track.audio_kbps, Some(128));
        assert_eq!(track.fps, Some(30.0));
        assert!(track.size_bytes.unwrap_or(0) > 0);
        assert!(track.file_path.is_file());
        let probed_track = inspector.probe(&track.file_path).await.unwrap();
        assert_eq!(probed_track.width, track.width);
        assert_eq!(probed_track.height, track.height);
        assert_eq!(probed_track.video_codec, "h264");
    }

    let audio_path = work_dir.join("audio.m4a");
    assert!(audio_path.is_file());
    assert!(std::fs::metadata(&audio_path).unwrap().len() > 0);

    let poster_path = artifacts.poster_path.expect("poster_path should be set");
    assert!(poster_path.is_file());
    assert!(std::fs::metadata(&poster_path).unwrap().len() > 0);

    let sprite_path = artifacts
        .storyboard_sprite_path
        .expect("storyboard_sprite_path should be set for 4s video");
    assert!(sprite_path.is_file());
    assert!(std::fs::metadata(&sprite_path).unwrap().len() > 0);

    let vtt_path = artifacts
        .storyboard_vtt_path
        .expect("storyboard_vtt_path should be set for 4s video");
    assert!(vtt_path.is_file());
    let vtt_body = std::fs::read_to_string(&vtt_path).unwrap();
    assert!(vtt_body.starts_with("WEBVTT"));
    assert!(vtt_body.contains("sprite.jpg#xywh=0,0,160,90"));

    {
        let pcts = recorded_progress.lock().unwrap();
        assert_eq!(pcts.last().copied(), Some(100));
        assert!(pcts.windows(2).all(|w| w[0] <= w[1]));
    }

    // Verify in-flight cancellation kills subprocess promptly
    let long_source = dir.path().join("long_source.mp4");
    let gen_long = tokio::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=20:size=1280x720:rate=30",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-pix_fmt",
            "yuv420p",
        ])
        .arg(&long_source)
        .output()
        .await
        .unwrap();
    assert!(gen_long.status.success());

    let long_probe = inspector.probe(&long_source).await.unwrap();
    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        cancel_trigger.cancel();
    });

    let cancel_req = TranscodeRequest {
        video_id: "vid_live_cancel".to_string(),
        input_path: long_source,
        output_dir: dir.path().join("work_cancel"),
        probe: long_probe,
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 6,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };

    let res = FfmpegTranscoder::new()
        .transcode(cancel_req, Arc::new(|_| {}), cancel)
        .await;
    assert_eq!(res, Err(CoreError::Cancelled));
}

#[tokio::test]
#[ignore = "requires ffmpeg/ffprobe installed locally"]
async fn live_ffmpeg_chunked_transcode_splits_encodes_and_concats_within_tolerance() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source_6s.mp4");
    let work_dir = dir.path().join("work_chunked");

    // Force GOP keyframes every 2s (60 frames @ 30fps) so `-f segment -segment_time 2`
    // splits cleanly into 3 chunks on a 6-second source.
    let gen = tokio::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=6:size=1280x720:rate=30",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=6",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            "60",
            "-keyint_min",
            "60",
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-shortest",
        ])
        .arg(&source_path)
        .output()
        .await
        .unwrap();
    assert!(
        gen.status.success(),
        "failed to generate 6s fixture: {}",
        String::from_utf8_lossy(&gen.stderr)
    );

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&source_path).await.unwrap();
    assert!((probe.duration_secs - 6.0).abs() <= 0.25);

    let recorded_progress = Arc::new(Mutex::new(Vec::<u8>::new()));
    let recorded_clone = Arc::clone(&recorded_progress);
    let sink: ProgressSink = Arc::new(move |pct| {
        recorded_clone.lock().unwrap().push(pct);
    });

    let req = TranscodeRequest {
        video_id: "vid_live_chunked".to_string(),
        input_path: source_path,
        output_dir: work_dir.clone(),
        probe: probe.clone(),
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 3,
        chunk_segment_secs: 2,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };

    let artifacts = FfmpegTranscoder::new()
        .transcode(req, sink, CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(artifacts.tracks.len(), 3);
    for track in &artifacts.tracks {
        assert_eq!(track.fps, Some(30.0));
        assert!(track.file_path.is_file());
        let probed_track = inspector.probe(&track.file_path).await.unwrap();
        assert_eq!(probed_track.width, track.width);
        assert_eq!(probed_track.height, track.height);
        assert_eq!(probed_track.video_codec, "h264");
        assert!(
            (probed_track.duration_secs - probe.duration_secs).abs() <= 0.25,
            "chunked track {} duration {} differed from source {}",
            track.profile_name,
            probed_track.duration_secs,
            probe.duration_secs
        );
    }

    let audio_path = work_dir.join("audio.m4a");
    assert!(audio_path.is_file());
    assert!(std::fs::metadata(&audio_path).unwrap().len() > 0);
    assert!(artifacts.poster_path.is_some_and(|p| p.is_file()));

    // Verify temp `_chunks_*` working directory was cleaned up.
    let leftover_chunks = std::fs::read_dir(&work_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().starts_with("_chunks_"));
    assert!(
        !leftover_chunks,
        "temporary _chunks_* dir should be removed"
    );

    let pcts = recorded_progress.lock().unwrap();
    assert_eq!(pcts.last().copied(), Some(100));
    assert!(pcts.windows(2).all(|w| w[0] <= w[1]));
}

fn has_leaked_chunks_dir(output_dir: &Path) -> bool {
    std::fs::read_dir(output_dir)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().starts_with("_chunks_"))
}

#[tokio::test]
#[ignore = "requires ffmpeg/ffprobe installed locally"]
async fn live_ffmpeg_chunked_transcode_handles_relative_output_dir_with_spaces() {
    // Use a relative staging path (`./.tmp_rel_chunk_...`) so Critical #1 (`ffmpeg -f concat`
    // resolving relative entries against `chunks_work_dir`) is exercised end-to-end.
    let rel_base = tempfile::Builder::new()
        .prefix(".tmp_rel_chunk_")
        .tempdir_in(".")
        .unwrap();
    let rel_dir_name = rel_base
        .path()
        .file_name()
        .expect("tempdir_in('.') should have a file_name");
    let rel_base_path = Path::new(".").join(rel_dir_name);
    let source_path = rel_base_path.join("source 6s.mp4");
    let rel_work_dir = rel_base_path.join("rel work dir");
    assert!(
        rel_work_dir.is_relative(),
        "expected relative output_dir, got {}",
        rel_work_dir.display()
    );

    let gen = tokio::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=6:size=640x360:rate=30",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=6",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            "60",
            "-keyint_min",
            "60",
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-shortest",
        ])
        .arg(&source_path)
        .output()
        .await
        .unwrap();
    assert!(
        gen.status.success(),
        "failed to generate relative fixture: {}",
        String::from_utf8_lossy(&gen.stderr)
    );

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&source_path).await.unwrap();

    let req = TranscodeRequest {
        video_id: "vid_rel_chunked".to_string(),
        input_path: source_path,
        output_dir: rel_work_dir.clone(),
        probe: probe.clone(),
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 3,
        chunk_segment_secs: 2,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };

    let artifacts = FfmpegTranscoder::new()
        .transcode(req, Arc::new(|_| {}), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(artifacts.tracks.len(), 1);
    let track = &artifacts.tracks[0];
    assert_eq!(track.profile_name, "360p");
    assert!(track.file_path.is_file());
    let probed_track = inspector.probe(&track.file_path).await.unwrap();
    assert!((probed_track.duration_secs - probe.duration_secs).abs() <= 0.25);
    assert!(rel_work_dir.join("audio.m4a").is_file());
    assert!(!has_leaked_chunks_dir(&rel_work_dir));
}

#[tokio::test]
#[ignore = "requires ffmpeg/ffprobe installed locally"]
async fn live_ffmpeg_chunked_falls_back_to_single_pass_when_single_gop_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("single_gop_4s.mp4");
    let work_dir = dir.path().join("work_single_gop");

    // Force a single keyframe at t=0 (`-g 300`) so `-f segment -segment_time 2` yields 1 chunk.
    let gen = tokio::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=4:size=640x360:rate=30",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=4",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            "300",
            "-keyint_min",
            "300",
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-shortest",
        ])
        .arg(&source_path)
        .output()
        .await
        .unwrap();
    assert!(
        gen.status.success(),
        "{}",
        String::from_utf8_lossy(&gen.stderr)
    );

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&source_path).await.unwrap();

    let req = TranscodeRequest {
        video_id: "vid_single_gop_fallback".to_string(),
        input_path: source_path,
        output_dir: work_dir.clone(),
        probe: probe.clone(),
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 2,
        chunk_segment_secs: 2,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };

    let artifacts = FfmpegTranscoder::new()
        .transcode(req, Arc::new(|_| {}), CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(artifacts.tracks.len(), 1);
    let probed_track = inspector
        .probe(&artifacts.tracks[0].file_path)
        .await
        .unwrap();
    assert!((probed_track.duration_secs - probe.duration_secs).abs() <= 0.25);
    assert!(work_dir.join("audio.m4a").is_file());
    assert!(artifacts.poster_path.is_some_and(|p| p.is_file()));
    assert!(!has_leaked_chunks_dir(&work_dir));
}

#[tokio::test]
#[ignore = "requires ffmpeg/ffprobe installed locally"]
async fn live_ffmpeg_chunked_transcode_handles_mid_run_cancel_drop_and_failure_without_leaking_chunks(
) {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source_8s_noaudio.mp4");

    let gen = tokio::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=8:size=1280x720:rate=30",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            "60",
            "-keyint_min",
            "60",
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
        ])
        .arg(&source_path)
        .output()
        .await
        .unwrap();
    assert!(
        gen.status.success(),
        "{}",
        String::from_utf8_lossy(&gen.stderr)
    );

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&source_path).await.unwrap();

    // 1) Mid-run cancellation inside chunk JoinSet -> CoreError::Cancelled + no leaked _chunks_*
    let cancel_dir = dir.path().join("work_chunk_cancel");
    let cancel = CancellationToken::new();
    let cancel_on_progress = cancel.clone();
    let sink_cancel: ProgressSink = Arc::new(move |pct| {
        if pct > 0 {
            cancel_on_progress.cancel();
        }
    });
    let cancel_req = TranscodeRequest {
        video_id: "vid_chunk_cancel".to_string(),
        input_path: source_path.clone(),
        output_dir: cancel_dir.clone(),
        probe: probe.clone(),
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 3,
        chunk_segment_secs: 2,
        chunk_max_parallel: 1,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };
    let cancel_res = FfmpegTranscoder::new()
        .transcode(cancel_req, sink_cancel, cancel)
        .await;
    assert_eq!(cancel_res, Err(CoreError::Cancelled));
    assert!(!has_leaked_chunks_dir(&cancel_dir));

    // 2) Dropped future mid-run -> RAII ChunksDirGuard removes _chunks_* synchronously
    let drop_dir = dir.path().join("work_chunk_drop");
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let tx_cell = Arc::new(Mutex::new(Some(tx)));
    let sink_drop: ProgressSink = Arc::new(move |pct| {
        if pct > 0 {
            if let Some(sender) = tx_cell.lock().unwrap().take() {
                let _ = sender.send(());
            }
        }
    });
    let drop_req = TranscodeRequest {
        video_id: "vid_chunk_drop".to_string(),
        input_path: source_path.clone(),
        output_dir: drop_dir.clone(),
        probe: probe.clone(),
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 3,
        chunk_segment_secs: 2,
        chunk_max_parallel: 1,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };
    let drop_transcoder = FfmpegTranscoder::new();
    tokio::select! {
        _ = rx => {}
        _ = drop_transcoder.transcode(drop_req, sink_drop, CancellationToken::new()) => {
            panic!("expected drop signal before chunked transcode completed");
        }
    }
    assert!(!has_leaked_chunks_dir(&drop_dir));

    // 3) Mid-run failure (probe claims audio exists when input has none) -> CoreError::Media + no leaked _chunks_*
    let fail_dir = dir.path().join("work_chunk_fail");
    let mut bad_probe = probe;
    bad_probe.has_audio = true;
    let fail_req = TranscodeRequest {
        video_id: "vid_chunk_fail".to_string(),
        input_path: source_path,
        output_dir: fail_dir.clone(),
        probe: bad_probe,
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 3,
        chunk_segment_secs: 2,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };
    let fail_res = FfmpegTranscoder::new()
        .transcode(fail_req, Arc::new(|_| {}), CancellationToken::new())
        .await;
    assert!(matches!(fail_res, Err(CoreError::Media(msg)) if !msg.is_empty()));
    assert!(!has_leaked_chunks_dir(&fail_dir));
}

#[test]
fn build_ffmpeg_args_with_options_honors_custom_preset_and_threads() {
    let dir = tempfile::tempdir().unwrap();
    let plan = test_plan_single_rung_with_audio();

    let args = stream_media::build_ffmpeg_args_with_options(
        &dir.path().join("in.mp4"),
        dir.path(),
        &plan,
        DetectedEncoder::Libx264,
        "superfast",
        4,
    );
    assert!(args.windows(2).any(|w| w == ["-threads", "4"]));
    assert!(args.windows(2).any(|w| w == ["-preset", "superfast"]));
    assert!(!args.windows(2).any(|w| w == ["-preset", "veryfast"]));

    assert!(
        stream_media::resolve_per_chunk_threads(3, 4)
            <= (std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(2)
                / 4)
            .max(1)
    );
    assert!(stream_media::resolve_per_chunk_threads(0, 2) >= 1);
}

#[test]
fn resolve_per_chunk_threads_respects_max_parallel_even_when_explicit_threads_set() {
    let cores = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(2);
    let max_parallel = 4usize;
    let expected_cap = (cores / max_parallel).max(1);
    assert!(
        stream_media::resolve_per_chunk_threads(64, max_parallel) <= expected_cap,
        "explicit thread override must not oversubscribe CPU across {max_parallel} concurrent chunks"
    );
    assert_eq!(stream_media::resolve_per_chunk_threads(1, max_parallel), 1);
}

#[test]
fn ffmpeg_args_preserve_rational_ntsc_fps_without_rounding() {
    let profiles = built_in_profiles();
    for (fps, expected_r) in [
        (23.976, "24000/1001"),
        (29.97, "30000/1001"),
        (59.94, "60000/1001"),
    ] {
        let probe = MediaProbe {
            width: 1280,
            height: 720,
            rotation_deg: 0,
            display_width: 1280,
            display_height: 720,
            fps,
            duration_secs: 10.0,
            has_audio: false,
            video_codec: "h264".into(),
            audio_codec: None,
            pix_fmt: Some("yuv420p".into()),
        };
        let plan =
            stream_media::AbrLadderPlanner::plan_from_params(&probe, &profiles, 4, 2).unwrap();
        let args = build_ffmpeg_args(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/work"),
            &plan,
            DetectedEncoder::Libx264,
        );
        assert!(
            args.windows(2).any(|w| w == ["-r", expected_r]),
            "expected -r {expected_r} for {fps}, got: {args:?}"
        );
    }
}
