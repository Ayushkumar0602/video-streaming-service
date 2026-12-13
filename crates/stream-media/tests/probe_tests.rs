use std::collections::HashSet;

use stream_core::{AccelMode, CoreError, MediaInspector, PackagerMode};
use stream_media::{
    build_encoder_probe_args, detect_capabilities, probe_encoder_usable, select_encoder,
    DetectedEncoder, FfprobeInspector, DEFAULT_VAAPI_DEVICE,
};

#[test]
fn parse_ffprobe_detects_portrait_display_matrix_and_missing_audio() {
    let sample = r#"{
      "format": { "duration": "12.5" },
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "h264",
          "pix_fmt": "yuv420p",
          "width": 1920,
          "height": 1080,
          "avg_frame_rate": "30000/1001",
          "side_data_list": [{ "side_data_type": "Display Matrix", "rotation": -90 }]
        }
      ]
    }"#;
    let probe = FfprobeInspector::parse_ffprobe_json(sample).unwrap();
    assert_eq!(probe.width, 1920);
    assert_eq!(probe.height, 1080);
    assert_eq!(probe.rotation_deg, -90);
    assert_eq!(probe.display_width, 1080);
    assert_eq!(probe.display_height, 1920);
    assert!(!probe.has_audio);
    assert_eq!(probe.video_codec, "h264");
    assert_eq!(probe.pix_fmt.as_deref(), Some("yuv420p"));
    assert_eq!(probe.audio_codec, None);
    assert!((probe.duration_secs - 12.5).abs() < 1e-6);
    assert!((probe.fps - 29.97).abs() < 0.05);
}

#[test]
fn parse_ffprobe_detects_legacy_tags_rotate_float_matrix_and_audio_stream() {
    let legacy = r#"{
      "format": { "duration": "45.25" },
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "hevc",
          "width": 3840,
          "height": 2160,
          "avg_frame_rate": "60/1",
          "tags": { "rotate": "270" }
        },
        {
          "codec_type": "audio",
          "codec_name": "aac"
        }
      ]
    }"#;
    let probe = FfprobeInspector::parse_ffprobe_json(legacy).unwrap();
    assert_eq!(probe.rotation_deg, 270);
    assert_eq!(probe.display_width, 2160);
    assert_eq!(probe.display_height, 3840);
    assert!(probe.has_audio);
    assert_eq!(probe.video_codec, "hevc");
    assert_eq!(probe.audio_codec.as_deref(), Some("aac"));
    assert!((probe.fps - 60.0).abs() < 1e-6);

    let float_matrix = r#"{
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "h264",
          "width": 1280,
          "height": 720,
          "duration": "8.0",
          "avg_frame_rate": "24/1",
          "side_data_list": [{ "side_data_type": "Display Matrix", "rotation": 180.0 }]
        }
      ]
    }"#;
    let probe_180 = FfprobeInspector::parse_ffprobe_json(float_matrix).unwrap();
    assert_eq!(probe_180.rotation_deg, 180);
    assert_eq!(probe_180.display_width, 1280);
    assert_eq!(probe_180.display_height, 720);
    assert!((probe_180.duration_secs - 8.0).abs() < 1e-6);
}

#[test]
fn parse_ffprobe_handles_vfr_abnormal_fps_with_r_frame_rate_and_safe_fallback() {
    let fallback_to_r_frame_rate = r#"{
      "format": { "duration": "10.0" },
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "h264",
          "width": 1280,
          "height": 720,
          "avg_frame_rate": "0/0",
          "r_frame_rate": "24000/1001"
        }
      ]
    }"#;
    let probe = FfprobeInspector::parse_ffprobe_json(fallback_to_r_frame_rate).unwrap();
    assert!((probe.fps - 23.976).abs() < 0.05);

    let abnormal_high = r#"{
      "format": { "duration": "10.0" },
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "h264",
          "width": 1280,
          "height": 720,
          "avg_frame_rate": "90000/1",
          "r_frame_rate": "1000/1"
        }
      ]
    }"#;
    let probe_abnormal = FfprobeInspector::parse_ffprobe_json(abnormal_high).unwrap();
    assert!((probe_abnormal.fps - 30.0).abs() < 1e-6);

    let zero_fps = r#"{
      "format": { "duration": "10.0" },
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "h264",
          "width": 1280,
          "height": 720,
          "avg_frame_rate": "0/1",
          "r_frame_rate": "0/0"
        }
      ]
    }"#;
    let probe_zero = FfprobeInspector::parse_ffprobe_json(zero_fps).unwrap();
    assert!((probe_zero.fps - 30.0).abs() < 1e-6);
}

#[test]
fn parse_ffprobe_rejects_missing_video_zero_dimensions_and_invalid_duration() {
    let audio_only = r#"{
      "format": { "duration": "10.0" },
      "streams": [{ "codec_type": "audio", "codec_name": "aac" }]
    }"#;
    assert!(matches!(
        FfprobeInspector::parse_ffprobe_json(audio_only),
        Err(CoreError::Media(_))
    ));

    let zero_dims = r#"{
      "format": { "duration": "10.0" },
      "streams": [{ "codec_type": "video", "codec_name": "h264", "width": 0, "height": 720 }]
    }"#;
    assert!(matches!(
        FfprobeInspector::parse_ffprobe_json(zero_dims),
        Err(CoreError::Media(_))
    ));

    let zero_duration = r#"{
      "format": { "duration": "0.0" },
      "streams": [{ "codec_type": "video", "codec_name": "h264", "width": 1280, "height": 720 }]
    }"#;
    assert!(matches!(
        FfprobeInspector::parse_ffprobe_json(zero_duration),
        Err(CoreError::Media(_))
    ));

    let missing_duration = r#"{
      "streams": [{ "codec_type": "video", "codec_name": "h264", "width": 1280, "height": 720 }]
    }"#;
    assert!(matches!(
        FfprobeInspector::parse_ffprobe_json(missing_duration),
        Err(CoreError::Media(_))
    ));

    let invalid_json = "{ not valid json";
    assert!(matches!(
        FfprobeInspector::parse_ffprobe_json(invalid_json),
        Err(CoreError::Media(_))
    ));
}

#[test]
fn parse_ffprobe_json_skips_attached_pic_cover_art() {
    let json = r#"{
      "format": { "duration": "12.5" },
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "mjpeg",
          "width": 600,
          "height": 600,
          "disposition": { "attached_pic": 1 }
        },
        {
          "codec_type": "video",
          "codec_name": "h264",
          "pix_fmt": "yuv420p",
          "width": 1920,
          "height": 1080,
          "avg_frame_rate": "30/1",
          "disposition": { "attached_pic": 0 }
        },
        {
          "codec_type": "audio",
          "codec_name": "aac"
        }
      ]
    }"#;
    let probe = FfprobeInspector::parse_ffprobe_json(json).unwrap();
    assert_eq!(probe.video_codec, "h264");
    assert_eq!(probe.width, 1920);
    assert_eq!(probe.height, 1080);
    assert_eq!(probe.pix_fmt.as_deref(), Some("yuv420p"));
}

#[test]
fn select_encoder_follows_priority_and_respects_accel_override() {
    let all_encoders = "\
 V..... libx264              libx264 H.264\n\
 V..... h264_vaapi           VA-API H.264\n\
 V..... h264_qsv             QuickSync H.264\n\
 V..... h264_nvenc           NVIDIA NVENC H.264\n\
 V..... h264_videotoolbox    VideoToolbox H.264\n";

    assert_eq!(
        select_encoder(all_encoders, AccelMode::Auto, None),
        DetectedEncoder::VideoToolbox
    );
    assert_eq!(
        select_encoder(all_encoders, AccelMode::Nvenc, None),
        DetectedEncoder::Nvenc
    );
    assert_eq!(
        select_encoder(all_encoders, AccelMode::Qsv, None),
        DetectedEncoder::Qsv
    );
    assert_eq!(
        select_encoder(all_encoders, AccelMode::Vaapi, None),
        DetectedEncoder::Vaapi
    );
    assert_eq!(
        select_encoder(all_encoders, AccelMode::Cpu, None),
        DetectedEncoder::Libx264
    );

    let nvenc_only = "\
 V..... libx264              libx264 H.264\n\
 V..... h264_nvenc           NVIDIA NVENC H.264\n";
    assert_eq!(
        select_encoder(nvenc_only, AccelMode::Auto, None),
        DetectedEncoder::Nvenc
    );
    assert_eq!(
        select_encoder(nvenc_only, AccelMode::VideoToolbox, None),
        DetectedEncoder::Libx264
    );

    let cpu_only = " V..... libx264              libx264 H.264\n";
    assert_eq!(
        select_encoder(cpu_only, AccelMode::Auto, None),
        DetectedEncoder::Libx264
    );

    // When ffmpeg reports HW encoders in -encoders (e.g. Debian), Auto falls back to Libx264
    // if none are in the verified usable set, or picks the highest-priority usable one.
    let empty_usable = HashSet::new();
    assert_eq!(
        select_encoder(all_encoders, AccelMode::Auto, Some(&empty_usable)),
        DetectedEncoder::Libx264
    );

    let vaapi_only_usable = HashSet::from([DetectedEncoder::Vaapi]);
    assert_eq!(
        select_encoder(all_encoders, AccelMode::Auto, Some(&vaapi_only_usable)),
        DetectedEncoder::Vaapi
    );

    assert_eq!(DetectedEncoder::VideoToolbox.as_str(), "h264_videotoolbox");
    assert_eq!(DetectedEncoder::Libx264.to_string(), "libx264");
}

#[test]
fn build_encoder_probe_args_includes_vaapi_device_and_hwupload() {
    let vaapi_args = build_encoder_probe_args(DetectedEncoder::Vaapi);
    let vaapi_joined = vaapi_args.join(" ");
    assert!(vaapi_joined.contains(&format!("-vaapi_device {DEFAULT_VAAPI_DEVICE}")));
    assert!(vaapi_joined.contains("-vf format=nv12,hwupload"));
    assert!(vaapi_joined.contains("-frames:v 1 -c:v h264_vaapi -f null -"));

    let vt_args = build_encoder_probe_args(DetectedEncoder::VideoToolbox).join(" ");
    assert!(!vt_args.contains("-vaapi_device"));
    assert!(!vt_args.contains("hwupload"));
    assert!(vt_args.contains(
        "-f lavfi -i nullsrc=s=64x64:d=0.1 -frames:v 1 -c:v h264_videotoolbox -f null -"
    ));
}

#[tokio::test]
async fn detect_capabilities_probes_local_toolchain() {
    let caps = detect_capabilities(AccelMode::Auto, PackagerMode::Auto).await;
    assert!(caps.ffmpeg_available);
    assert!(caps.ffprobe_available);
    assert!(
        probe_encoder_usable(caps.encoder).await,
        "selected encoder {:?} should pass 1-frame null probe",
        caps.encoder
    );
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    assert!(
        matches!(
            caps.encoder,
            DetectedEncoder::VideoToolbox | DetectedEncoder::Libx264
        ),
        "unexpected encoder on macOS arm64: {:?}",
        caps.encoder
    );

    let cpu_caps = detect_capabilities(AccelMode::Cpu, PackagerMode::Ffmpeg).await;
    assert_eq!(cpu_caps.encoder, DetectedEncoder::Libx264);
}

#[tokio::test]
async fn ffprobe_inspector_probes_missing_file_with_media_error() {
    let inspector = FfprobeInspector::new();
    let err = inspector
        .probe(std::path::Path::new(
            "/nonexistent/stream-media-missing.mp4",
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Media(_)));
}

#[tokio::test]
async fn ffprobe_inspector_probes_real_generated_mp4_file() {
    let dir = tempfile::tempdir().unwrap();
    let clip_path = dir.path().join("sample.mp4");
    let status = tokio::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=1:size=320x240:rate=25",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-shortest",
        ])
        .arg(&clip_path)
        .output()
        .await
        .unwrap();
    assert!(
        status.status.success(),
        "ffmpeg fixture generation failed: {}",
        String::from_utf8_lossy(&status.stderr)
    );

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&clip_path).await.unwrap();
    assert_eq!(probe.width, 320);
    assert_eq!(probe.height, 240);
    assert_eq!(probe.display_width, 320);
    assert_eq!(probe.display_height, 240);
    assert_eq!(probe.rotation_deg, 0);
    assert!(probe.has_audio);
    assert_eq!(probe.video_codec, "h264");
    assert_eq!(probe.audio_codec.as_deref(), Some("aac"));
    assert!((probe.fps - 25.0).abs() < 0.5);
    assert!(probe.duration_secs >= 0.9 && probe.duration_secs <= 1.2);
}

#[test]
fn detected_encoder_serializes_to_canonical_ffmpeg_name() {
    assert_eq!(
        serde_json::to_string(&DetectedEncoder::VideoToolbox).unwrap(),
        "\"h264_videotoolbox\""
    );
    assert_eq!(
        serde_json::to_string(&DetectedEncoder::Libx264).unwrap(),
        "\"libx264\""
    );
}

#[test]
fn parse_stream_timings_preserves_finite_negative_start_times() {
    let json = r#"{
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "h264",
          "start_time": "-0.040000"
        },
        {
          "codec_type": "audio",
          "codec_name": "aac",
          "start_time": "-0.100000"
        }
      ]
    }"#;
    let timing = FfprobeInspector::parse_stream_timings(json).unwrap();
    assert!((timing.video_start_time - (-0.04)).abs() < 1e-6);
    assert!((timing.audio_start_time.unwrap() - (-0.10)).abs() < 1e-6);
    assert!((timing.av_start_offset_secs - 0.06).abs() < 1e-6);
}

#[tokio::test]
async fn media_inspector_trait_probe_with_cancel_respects_pre_cancelled_token() {
    let inspector: std::sync::Arc<dyn MediaInspector> =
        std::sync::Arc::new(FfprobeInspector::new());
    let cancel = tokio_util::sync::CancellationToken::new();
    cancel.cancel();
    let err = inspector
        .probe_with_cancel(std::path::Path::new("/nonexistent/file.mp4"), cancel)
        .await
        .unwrap_err();
    assert_eq!(err, CoreError::Cancelled);
}
