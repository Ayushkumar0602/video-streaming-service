use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use stream_core::{
    built_in_profiles, validate_encode_preset, validate_max_fps, AccelMode, CoreError,
    DetectedEncoder, MediaCapabilities, MediaDefaultsSpec, MediaInspector, MediaProbe,
    PackagerMode, ProgressSink, TranscodeEngine, TranscodeRequest, TranscoderConfig,
    WorkerTranscodeOptions,
};
use stream_media::hw::{
    build_hw_scale_probe_args, detect_capabilities, has_filter, has_hwaccel,
    supports_hw_scale_from_filters, supports_hw_scale_from_probes, DEFAULT_VAAPI_DEVICE,
};
use stream_media::process::{run_sandboxed_command, SubprocessLimits};
use stream_media::{
    build_chunk_video_args_with_hw_options, build_ffmpeg_args_with_hw_options,
    is_10bit_or_hdr_pix_fmt, is_zero_copy_hw_compatible, map_nvenc_preset, map_qsv_preset,
    max_fps_exceeds_cap, resolve_effective_preset, AbrLadderPlanner, AbrPlan, FfmpegTranscoder,
    FfprobeInspector, PlannedRung, VideoTranscodeOptions,
};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

fn two_rung_plan(target_fps: u32, max_fps: Option<u32>) -> AbrPlan {
    let profiles = built_in_profiles();
    AbrPlan {
        rungs: vec![
            PlannedRung {
                profile: profiles[2].clone(), // 720p
                target_width: 1280,
                target_height: 720,
                gop_frames: target_fps * 2,
            },
            PlannedRung {
                profile: profiles[0].clone(), // 360p
                target_width: 640,
                target_height: 360,
                gop_frames: target_fps * 2,
            },
        ],
        target_fps,
        target_fps_rational: None,
        max_fps,
        include_audio: false,
        segment_duration_secs: 4,
    }
}

fn single_rung_plan(target_fps: u32, max_fps: Option<u32>) -> AbrPlan {
    let profiles = built_in_profiles();
    AbrPlan {
        rungs: vec![PlannedRung {
            profile: profiles[2].clone(), // 720p
            target_width: 1280,
            target_height: 720,
            gop_frames: target_fps * 2,
        }],
        target_fps,
        target_fps_rational: None,
        max_fps,
        include_audio: true,
        segment_duration_secs: 4,
    }
}

#[test]
fn nvenc_with_cuda_scale_builds_zero_copy_gpu_filtergraph() {
    let plan = two_rung_plan(30, None);
    let args = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Nvenc,
        VideoTranscodeOptions {
            preset: "veryfast",
            threads: 0,
            supports_hw_scale: true,
            tonemap_hdr: false,
        },
    );
    let joined = args.join(" ");

    let hwaccel_pos = joined
        .find("-hwaccel cuda -hwaccel_output_format cuda")
        .expect("CUDA hwaccel flags must be present");
    let input_pos = joined
        .find("-i /tmp/in.mp4")
        .expect("-i input must be present");
    assert!(
        hwaccel_pos < input_pos,
        "CUDA hwaccel flags must precede -i input: {joined}"
    );
    assert!(joined.contains("[0:V:0]setpts=PTS-STARTPTS,split=2[v0_in][v1_in]"));
    assert!(joined.contains("[v0_in]scale_cuda=w=1280:h=720:format=yuv420p[v0]"));
    assert!(joined.contains("[v1_in]scale_cuda=w=640:h=360:format=yuv420p[v1]"));
    assert!(!joined.contains("flags=lanczos"));
    assert!(!joined.contains("-pix_fmt yuv420p"));
    assert!(joined.contains("-c:v h264_nvenc"));
    assert!(joined.contains("-preset p2"));
    assert!(joined.contains("-spatial-aq 1"));
    assert!(joined.contains("-rc vbr"));

    let medium_args = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &single_rung_plan(30, None),
        DetectedEncoder::Nvenc,
        VideoTranscodeOptions {
            preset: "medium",
            threads: 2,
            supports_hw_scale: true,
            tonemap_hdr: false,
        },
    )
    .join(" ");
    assert!(medium_args
        .contains("[0:V:0]setpts=PTS-STARTPTS,scale_cuda=w=1280:h=720:format=yuv420p[v0]"));
    assert!(medium_args.contains("-preset p4"));
    assert!(medium_args.contains("-spatial-aq 1"));

    assert_eq!(map_nvenc_preset("ultrafast"), "p1");
    assert_eq!(map_nvenc_preset("superfast"), "p1");
    assert_eq!(map_nvenc_preset("veryfast"), "p2");
    assert_eq!(map_nvenc_preset("faster"), "p3");
    assert_eq!(map_nvenc_preset("fast"), "p3");
    assert_eq!(map_nvenc_preset("medium"), "p4");
    assert_eq!(map_nvenc_preset("slow"), "p5");
    assert_eq!(map_nvenc_preset("slower"), "p6");
    assert_eq!(map_nvenc_preset("veryslow"), "p7");
    assert_eq!(map_nvenc_preset("p6"), "p6");
}

#[test]
fn nvenc_without_cuda_scale_falls_back_gracefully() {
    let plan = two_rung_plan(30, None);
    let args = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Nvenc,
        VideoTranscodeOptions {
            preset: "veryfast",
            threads: 0,
            supports_hw_scale: false,
            tonemap_hdr: false,
        },
    );
    let joined = args.join(" ");

    assert!(!joined.contains("-hwaccel cuda"));
    assert!(!joined.contains("-hwaccel_output_format cuda"));
    assert!(!joined.contains("scale_cuda"));
    assert!(joined.contains("[0:V:0]setpts=PTS-STARTPTS,format=yuv420p,split=2[v0_in][v1_in]"));
    assert!(joined.contains("[v0_in]scale=1280:720:flags=lanczos[v0]"));
    assert!(joined.contains("[v1_in]scale=640:360:flags=lanczos[v1]"));
    assert!(joined.contains("-c:v h264_nvenc"));
    assert!(joined.contains("-preset p2"));
    assert!(joined.contains("-spatial-aq 1"));
    assert!(joined.contains("-pix_fmt yuv420p"));
}

#[test]
fn qsv_and_vaapi_zero_copy_vs_fallback_filtergraphs() {
    let plan = two_rung_plan(30, None);

    let qsv_hw = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Qsv,
        VideoTranscodeOptions {
            preset: "faster",
            threads: 0,
            supports_hw_scale: true,
            tonemap_hdr: false,
        },
    )
    .join(" ");
    let qsv_pos = qsv_hw
        .find("-hwaccel qsv -hwaccel_output_format qsv")
        .expect("QSV hwaccel flags must be present");
    assert!(qsv_pos < qsv_hw.find("-i /tmp/in.mp4").unwrap());
    assert!(qsv_hw.contains("[v0_in]scale_qsv=w=1280:h=720:format=nv12[v0]"));
    assert!(qsv_hw.contains("[v1_in]scale_qsv=w=640:h=360:format=nv12[v1]"));
    assert!(qsv_hw.contains("-c:v h264_qsv -preset faster"));
    assert!(!qsv_hw.contains("-pix_fmt yuv420p"));

    let qsv_cpu = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Qsv,
        VideoTranscodeOptions {
            preset: "faster",
            threads: 0,
            supports_hw_scale: false,
            tonemap_hdr: false,
        },
    )
    .join(" ");
    assert!(!qsv_cpu.contains("-hwaccel qsv"));
    assert!(!qsv_cpu.contains("scale_qsv"));
    assert!(qsv_cpu.contains("[v0_in]scale=1280:720:flags=lanczos[v0]"));
    assert!(qsv_cpu.contains("-pix_fmt yuv420p"));

    let vaapi_hw = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Vaapi,
        VideoTranscodeOptions {
            preset: "veryfast",
            threads: 0,
            supports_hw_scale: true,
            tonemap_hdr: false,
        },
    )
    .join(" ");
    let vaapi_pos = vaapi_hw
        .find(&format!(
            "-vaapi_device {DEFAULT_VAAPI_DEVICE} -hwaccel vaapi -hwaccel_output_format vaapi"
        ))
        .expect("VAAPI zero-copy flags must be present");
    assert!(vaapi_pos < vaapi_hw.find("-i /tmp/in.mp4").unwrap());
    assert!(vaapi_hw.contains("[v0_in]scale_vaapi=w=1280:h=720:format=nv12[v0]"));
    assert!(vaapi_hw.contains("[v1_in]scale_vaapi=w=640:h=360:format=nv12[v1]"));
    assert!(!vaapi_hw.contains("hwupload"));
    assert!(!vaapi_hw.contains("-pix_fmt yuv420p"));

    let vaapi_cpu = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Vaapi,
        VideoTranscodeOptions {
            preset: "veryfast",
            threads: 0,
            supports_hw_scale: false,
            tonemap_hdr: false,
        },
    )
    .join(" ");
    assert!(!vaapi_cpu.contains("-hwaccel_output_format vaapi"));
    assert!(!vaapi_cpu.contains("scale_vaapi"));
    assert!(vaapi_cpu.contains("[v0_in]scale=1280:720:flags=lanczos,format=nv12,hwupload[v0]"));
}

#[test]
fn max_fps_caps_60fps_output_rungs() {
    let probe_60 = MediaProbe {
        width: 1920,
        height: 1080,
        rotation_deg: 0,
        display_width: 1920,
        display_height: 1080,
        fps: 60.0,
        duration_secs: 10.0,
        has_audio: true,
        video_codec: "h264".to_string(),
        audio_codec: Some("aac".to_string()),
        pix_fmt: Some("yuv420p".to_string()),
    };
    let cfg = TranscoderConfig {
        max_fps: Some(30),
        segment_duration_secs: 4,
        keyframe_interval_secs: 2,
        ..TranscoderConfig::default()
    };

    let plan = AbrLadderPlanner::plan(&probe_60, &built_in_profiles(), &cfg).unwrap();
    assert_eq!(plan.target_fps, 30);
    assert_eq!(plan.max_fps, Some(30));
    assert_eq!(plan.rungs[0].gop_frames, 60);

    let cpu_joined = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in60.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Libx264,
        VideoTranscodeOptions::default(),
    )
    .join(" ");
    assert!(cpu_joined.contains("setpts=PTS-STARTPTS,fps=30,format=yuv420p"));
    assert!(cpu_joined.contains("-fps_mode cfr -r 30 -g 60 -keyint_min 60"));

    let chunk_joined = build_chunk_video_args_with_hw_options(
        Path::new("/tmp/chunk_0000.mkv"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Nvenc,
        VideoTranscodeOptions {
            preset: "medium",
            threads: 2,
            supports_hw_scale: true,
            tonemap_hdr: false,
        },
    )
    .join(" ");
    assert!(chunk_joined.contains("-hwaccel cuda -hwaccel_output_format cuda"));
    assert!(chunk_joined.contains("scale_cuda=w=1920:h=1080:format=yuv420p"));
    // GPU zero-copy frames must not pass through CPU fps filter, relying on -fps_mode cfr -r 30 instead
    assert!(!chunk_joined.contains(",fps=30"));
    assert!(chunk_joined.contains("-fps_mode cfr -r 30 -g 60 -keyint_min 60"));

    // Never upsamples a 24fps source when max_fps is higher (e.g. 30)
    let probe_24 = MediaProbe {
        fps: 24.0,
        ..probe_60
    };
    let plan_24 = AbrLadderPlanner::plan(&probe_24, &built_in_profiles(), &cfg).unwrap();
    assert_eq!(plan_24.target_fps, 24);
    assert_eq!(plan_24.rungs[0].gop_frames, 48);
}

#[test]
fn hw_filter_probe_parsing_detects_scale_filters_and_hwaccels() {
    let filters_with_cuda_vaapi = "\
Filters:\n\
  T.. = Timeline support\n\
  .S. = Slice threading\n\
  ------\n\
 .. scale             V->V       Scale the input video size.\n\
 .. scale_cuda        V->V       GPU accelerated video resizer\n\
 .. scale_vaapi       V->V       Scale to/from VAAPI surfaces.\n";

    let hwaccels_cuda = "Hardware acceleration methods:\ncuda\nvideotoolbox\n";

    assert!(has_filter(filters_with_cuda_vaapi, "scale_cuda"));
    assert!(has_filter(filters_with_cuda_vaapi, "scale_vaapi"));
    assert!(!has_filter(filters_with_cuda_vaapi, "scale_qsv"));
    assert!(!has_filter(filters_with_cuda_vaapi, "Timeline"));

    assert!(has_hwaccel(hwaccels_cuda, "cuda"));
    assert!(!has_hwaccel(hwaccels_cuda, "vaapi"));
    assert!(!has_hwaccel(hwaccels_cuda, "methods:"));

    assert!(supports_hw_scale_from_filters(
        filters_with_cuda_vaapi,
        DetectedEncoder::Nvenc
    ));
    assert!(!supports_hw_scale_from_filters(
        filters_with_cuda_vaapi,
        DetectedEncoder::Qsv
    ));
    assert!(!supports_hw_scale_from_filters(
        filters_with_cuda_vaapi,
        DetectedEncoder::VideoToolbox
    ));
    assert!(!supports_hw_scale_from_filters(
        filters_with_cuda_vaapi,
        DetectedEncoder::Libx264
    ));

    assert!(supports_hw_scale_from_probes(
        filters_with_cuda_vaapi,
        hwaccels_cuda,
        DetectedEncoder::Nvenc
    ));
    assert!(!supports_hw_scale_from_probes(
        filters_with_cuda_vaapi,
        hwaccels_cuda,
        DetectedEncoder::Vaapi
    ));
}

#[test]
fn max_fps_validation_and_serde_backwards_compat() {
    assert!(validate_max_fps(None).is_ok());
    assert!(validate_max_fps(Some(1)).is_ok());
    assert!(validate_max_fps(Some(30)).is_ok());
    assert!(validate_max_fps(Some(240)).is_ok());
    assert!(matches!(
        validate_max_fps(Some(0)),
        Err(CoreError::Validation(_))
    ));
    assert!(matches!(
        validate_max_fps(Some(241)),
        Err(CoreError::Validation(_))
    ));

    let caps: MediaCapabilities =
        serde_json::from_str(r#"{"ffmpeg_available":true,"ffprobe_available":true,"shaka_available":false,"encoder":"libx264"}"#)
            .unwrap();
    assert!(!caps.supports_hw_scale);

    let cfg: TranscoderConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(cfg.max_fps, None);

    let media_defaults: MediaDefaultsSpec = serde_json::from_str("{}").unwrap();
    assert_eq!(media_defaults.max_fps, None);

    let worker_opts: WorkerTranscodeOptions = serde_json::from_str("{}").unwrap();
    assert_eq!(worker_opts.max_fps, None);

    // Ensure TranscodeRequest compiles with max_fps
    let req_json = serde_json::to_string(&TranscodeRequest {
        video_id: "v1".into(),
        input_path: "/tmp/in.mp4".into(),
        output_dir: "/tmp/out".into(),
        probe: MediaProbe {
            width: 1280,
            height: 720,
            rotation_deg: 0,
            display_width: 1280,
            display_height: 720,
            fps: 60.0,
            duration_secs: 5.0,
            has_audio: false,
            video_codec: "h264".into(),
            audio_codec: None,
            pix_fmt: None,
        },
        profiles: built_in_profiles(),
        accel: stream_core::AccelMode::Auto,
        segment_duration_secs: 4,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 2,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: Some(30),
        encryption: None,
    })
    .unwrap();
    let decoded_req: TranscodeRequest = serde_json::from_str(&req_json).unwrap();
    assert_eq!(decoded_req.max_fps, Some(30));
}

#[tokio::test]
async fn detect_capabilities_populates_supports_hw_scale_cleanly() {
    let cpu_caps = detect_capabilities(AccelMode::Cpu, PackagerMode::Ffmpeg).await;
    assert_eq!(cpu_caps.encoder, DetectedEncoder::Libx264);
    assert!(!cpu_caps.supports_hw_scale);

    let auto_caps = detect_capabilities(AccelMode::Auto, PackagerMode::Auto).await;
    #[cfg(target_os = "macos")]
    assert!(!auto_caps.supports_hw_scale);
    let _ = auto_caps;
}

#[tokio::test]
async fn live_ffmpeg_transcode_caps_60fps_source_to_30fps_and_disables_remux() {
    let dir = tempfile::tempdir().unwrap();
    let input_mp4 = dir.path().join("src_60fps.mp4");
    let output_dir = dir.path().join("out");

    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc=duration=1:size=640x360:rate=60",
        "-f",
        "lavfi",
        "-i",
        "anullsrc=r=48000:cl=stereo",
        "-t",
        "1",
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p",
        "-c:a",
        "aac",
        "-shortest",
    ]);
    cmd.arg(&input_mp4);
    let gen = run_sandboxed_command(
        cmd,
        SubprocessLimits::for_probe(Duration::from_secs(20)),
        &CancellationToken::new(),
        None,
    )
    .await
    .unwrap();
    assert!(gen.status.success(), "{}", gen.stderr_tail_joined());

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&input_mp4).await.unwrap();
    assert!(
        (probe.fps - 60.0).abs() < 1.0,
        "expected ~60fps, got {}",
        probe.fps
    );

    let profiles = vec![built_in_profiles()
        .into_iter()
        .find(|p| p.name == "360p")
        .unwrap()];
    let req = TranscodeRequest {
        video_id: "vid_cap_30".into(),
        input_path: input_mp4,
        output_dir,
        probe,
        profiles,
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 1,
        remux_if_compatible: true,
        encode_preset: Some("ultrafast".into()),
        ffmpeg_threads: 1,
        max_fps: Some(30),
        encryption: None,
    };

    let progress: ProgressSink = Arc::new(|_| {});
    let artifacts = FfmpegTranscoder::with_encoder(DetectedEncoder::Libx264)
        .transcode(req, progress, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(artifacts.tracks.len(), 1);
    assert_eq!(artifacts.tracks[0].fps, Some(30.0));

    let out_probe = inspector
        .probe(&artifacts.tracks[0].file_path)
        .await
        .unwrap();
    assert!(
        (out_probe.fps - 30.0).abs() < 0.5,
        "expected transcoded output capped at ~30fps, got {}",
        out_probe.fps
    );
}

#[test]
fn zero_copy_hw_compatibility_gates_rotation_pix_fmt_and_codec() {
    let base = MediaProbe {
        width: 1920,
        height: 1080,
        rotation_deg: 0,
        display_width: 1920,
        display_height: 1080,
        fps: 30.0,
        duration_secs: 10.0,
        has_audio: true,
        video_codec: "h264".to_string(),
        audio_codec: Some("aac".to_string()),
        pix_fmt: Some("yuv420p".to_string()),
    };
    assert!(is_zero_copy_hw_compatible(&base));

    for pix in ["nv12", "yuvj420p", "YUV420P"] {
        let p = MediaProbe {
            pix_fmt: Some(pix.to_string()),
            ..base.clone()
        };
        assert!(is_zero_copy_hw_compatible(&p), "expected {pix} compatible");
    }
    assert!(is_zero_copy_hw_compatible(&MediaProbe {
        pix_fmt: None,
        ..base.clone()
    }));

    for bad_pix in ["yuv422p10le", "yuv420p10le", "p010le", "yuv444p"] {
        let p = MediaProbe {
            pix_fmt: Some(bad_pix.to_string()),
            ..base.clone()
        };
        assert!(
            !is_zero_copy_hw_compatible(&p),
            "expected {bad_pix} to fall back to CPU decode/scale"
        );
    }

    for rot in [90, 180, 270, -90] {
        let p = MediaProbe {
            rotation_deg: rot,
            ..base.clone()
        };
        assert!(
            !is_zero_copy_hw_compatible(&p),
            "expected rotated ({rot}) input to fall back to CPU scale"
        );
    }

    for bad_codec in ["prores", "mpeg2video", "theora"] {
        let p = MediaProbe {
            video_codec: bad_codec.to_string(),
            ..base.clone()
        };
        assert!(
            !is_zero_copy_hw_compatible(&p),
            "expected codec {bad_codec} to fall back to CPU decode/scale"
        );
    }
    for ok_codec in ["hevc", "h265", "vp9", "av1"] {
        let p = MediaProbe {
            video_codec: ok_codec.to_string(),
            ..base.clone()
        };
        assert!(is_zero_copy_hw_compatible(&p));
    }
}

#[test]
fn build_hw_scale_probe_args_builds_1frame_filtergraph_probes() {
    let nvenc = build_hw_scale_probe_args(DetectedEncoder::Nvenc)
        .expect("NVENC should build CUDA scale probe")
        .join(" ");
    assert!(nvenc.contains("-init_hw_device cuda=cu:0"));
    assert!(nvenc.contains("hwupload_cuda,scale_cuda=w=32:h=32:format=yuv420p"));
    assert!(nvenc.contains("-c:v h264_nvenc"));
    assert!(nvenc.contains("-frames:v 1"));

    let qsv = build_hw_scale_probe_args(DetectedEncoder::Qsv)
        .expect("QSV should build QSV scale probe")
        .join(" ");
    assert!(qsv.contains("-init_hw_device qsv=hw"));
    assert!(qsv.contains("scale_qsv=w=32:h=32:format=nv12"));
    assert!(qsv.contains("-c:v h264_qsv"));

    let vaapi = build_hw_scale_probe_args(DetectedEncoder::Vaapi)
        .expect("VAAPI should build VAAPI scale probe")
        .join(" ");
    assert!(vaapi.contains(&format!("-vaapi_device {DEFAULT_VAAPI_DEVICE}")));
    assert!(vaapi.contains("scale_vaapi=w=32:h=32:format=nv12"));
    assert!(vaapi.contains("-c:v h264_vaapi"));

    assert_eq!(
        build_hw_scale_probe_args(DetectedEncoder::VideoToolbox),
        None
    );
    assert_eq!(build_hw_scale_probe_args(DetectedEncoder::Libx264), None);
}

#[test]
fn slow_slower_veryslow_presets_validate_resolve_and_map_to_nvenc() {
    for (preset, expected_nvenc) in [("slow", "p5"), ("slower", "p6"), ("veryslow", "p7")] {
        let validated = validate_encode_preset(preset).unwrap();
        assert_eq!(validated, preset);
        assert_eq!(resolve_effective_preset(Some(preset)), preset);

        let args = build_ffmpeg_args_with_hw_options(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/work"),
            &single_rung_plan(30, None),
            DetectedEncoder::Nvenc,
            VideoTranscodeOptions {
                preset,
                threads: 0,
                supports_hw_scale: true,
                tonemap_hdr: false,
            },
        )
        .join(" ");
        assert!(
            args.contains(&format!("-preset {expected_nvenc}")),
            "expected -preset {expected_nvenc} for {preset}, got: {args}"
        );
    }
}

#[test]
fn max_fps_exceeds_cap_handles_fractional_and_non_finite_fps() {
    assert!(!max_fps_exceeds_cap(29.97, Some(30)));
    assert!(!max_fps_exceeds_cap(30.0, Some(30)));
    assert!(max_fps_exceeds_cap(30.4, Some(30)));
    assert!(max_fps_exceeds_cap(f64::NAN, Some(24)));
    assert!(!max_fps_exceeds_cap(f64::NAN, Some(30)));
    assert!(max_fps_exceeds_cap(f64::INFINITY, Some(24)));
    assert!(!max_fps_exceeds_cap(60.0, None));
}

#[tokio::test]
async fn live_ffmpeg_transcodes_fractional_fps_over_cap_without_remux_bypass() {
    let dir = tempfile::tempdir().unwrap();
    let input_mp4 = dir.path().join("src_31fps.mp4");
    let output_dir = dir.path().join("out");

    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc=duration=1:size=640x360:rate=304/10",
        "-f",
        "lavfi",
        "-i",
        "anullsrc=r=48000:cl=stereo",
        "-t",
        "1",
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p",
        "-c:a",
        "aac",
        "-shortest",
    ]);
    cmd.arg(&input_mp4);
    let gen = run_sandboxed_command(
        cmd,
        SubprocessLimits::for_probe(Duration::from_secs(20)),
        &CancellationToken::new(),
        None,
    )
    .await
    .unwrap();
    assert!(gen.status.success(), "{}", gen.stderr_tail_joined());

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&input_mp4).await.unwrap();
    assert!(
        (probe.fps - 30.4).abs() < 0.2,
        "expected ~30.4fps, got {}",
        probe.fps
    );
    assert_eq!(probe.pix_fmt.as_deref(), Some("yuv420p"));

    let profiles = vec![built_in_profiles()
        .into_iter()
        .find(|p| p.name == "360p")
        .unwrap()];
    let req = TranscodeRequest {
        video_id: "vid_cap_304".into(),
        input_path: input_mp4,
        output_dir,
        probe,
        profiles,
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 1,
        remux_if_compatible: true,
        encode_preset: Some("slow".into()),
        ffmpeg_threads: 1,
        max_fps: Some(30),
        encryption: None,
    };

    let progress: ProgressSink = Arc::new(|_| {});
    let artifacts = FfmpegTranscoder::with_encoder(DetectedEncoder::Libx264)
        .with_hw_scale(true)
        .transcode(req, progress, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(artifacts.tracks.len(), 1);
    assert_eq!(artifacts.tracks[0].fps, Some(30.0));

    let out_probe = inspector
        .probe(&artifacts.tracks[0].file_path)
        .await
        .unwrap();
    assert!(
        (out_probe.fps - 30.0).abs() < 0.2,
        "expected 30.4fps source to re-encode to 30fps instead of remuxing, got {}",
        out_probe.fps
    );
}

#[test]
fn qsv_preset_mapping_and_hdr_tonemap_filtergraph() {
    assert_eq!(map_qsv_preset("ultrafast"), "veryfast");
    assert_eq!(map_qsv_preset("superfast"), "veryfast");
    assert_eq!(map_qsv_preset("veryfast"), "veryfast");
    assert_eq!(map_qsv_preset("faster"), "faster");
    assert_eq!(map_qsv_preset("fast"), "fast");
    assert_eq!(map_qsv_preset("medium"), "medium");
    assert_eq!(map_qsv_preset("slow"), "slow");
    assert_eq!(map_qsv_preset("slower"), "slower");
    assert_eq!(map_qsv_preset("veryslow"), "veryslow");

    let qsv_args = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &single_rung_plan(30, None),
        DetectedEncoder::Qsv,
        VideoTranscodeOptions {
            preset: "ultrafast",
            threads: 0,
            supports_hw_scale: false,
            tonemap_hdr: false,
        },
    )
    .join(" ");
    assert!(qsv_args.contains("-c:v h264_qsv -preset veryfast"));
    assert!(!qsv_args.contains("-preset ultrafast"));

    assert!(is_10bit_or_hdr_pix_fmt(Some("yuv420p10le")));
    assert!(is_10bit_or_hdr_pix_fmt(Some("p010le")));
    assert!(!is_10bit_or_hdr_pix_fmt(Some("yuv420p")));

    let hdr_args = build_ffmpeg_args_with_hw_options(
        Path::new("/tmp/hdr.mp4"),
        Path::new("/tmp/work"),
        &two_rung_plan(30, None),
        DetectedEncoder::Nvenc,
        VideoTranscodeOptions {
            preset: "veryfast",
            threads: 0,
            supports_hw_scale: true,
            tonemap_hdr: true,
        },
    )
    .join(" ");
    assert!(hdr_args.contains(
        "[0:V:0]setpts=PTS-STARTPTS,zscale=t=linear:npl=100,format=gbrpf32le,zscale=p=bt709,tonemap=tonemap=hable:desat=0,zscale=t=bt709:m=bt709:r=tv,format=yuv420p,split=2[v0_in][v1_in]"
    ));
    assert!(hdr_args.contains("-color_primaries bt709 -color_trc bt709 -colorspace bt709"));
    assert!(!hdr_args.contains("scale_cuda"));

    assert!(!stream_media::FfprobeInspector::is_hdr_stream_json(
        r#"{"streams":[{"codec_type":"video","pix_fmt":"yuv420p10le","color_transfer":"bt709","color_primaries":"bt709","color_space":"bt709"}]}"#
    ));
    assert!(stream_media::FfprobeInspector::is_hdr_stream_json(
        r#"{"streams":[{"codec_type":"video","pix_fmt":"yuv420p10le","color_transfer":"smpte2084","color_primaries":"bt2020","color_space":"bt2020nc"}]}"#
    ));
    assert!(stream_media::has_filter(
        " .S zscale V->V scale via libzimg",
        "zscale"
    ));
    assert!(!stream_media::has_filter(" .S scale V->V scale", "zscale"));
}

#[tokio::test]
async fn live_ffmpeg_transcodes_10bit_hdr_input_with_tonemap_to_sdr() {
    let dir = tempfile::tempdir().unwrap();
    let hdr_mp4 = dir.path().join("hdr10.mp4");
    let out_dir = dir.path().join("out");

    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc=duration=1:size=640x360:rate=24",
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p10le",
        "-color_primaries",
        "bt2020",
        "-color_trc",
        "smpte2084",
        "-colorspace",
        "bt2020nc",
    ]);
    cmd.arg(&hdr_mp4);
    let gen = run_sandboxed_command(
        cmd,
        SubprocessLimits::for_probe(Duration::from_secs(20)),
        &CancellationToken::new(),
        None,
    )
    .await
    .unwrap();
    assert!(gen.status.success(), "{}", gen.stderr_tail_joined());

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&hdr_mp4).await.unwrap();
    assert_eq!(probe.pix_fmt.as_deref(), Some("yuv420p10le"));

    let profiles = vec![built_in_profiles()
        .into_iter()
        .find(|p| p.name == "360p")
        .unwrap()];
    let req = TranscodeRequest {
        video_id: "vid_hdr_tonemap".into(),
        input_path: hdr_mp4,
        output_dir: out_dir,
        probe,
        profiles,
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 1,
        remux_if_compatible: false,
        encode_preset: Some("ultrafast".into()),
        ffmpeg_threads: 1,
        max_fps: None,
        encryption: None,
    };

    let artifacts = FfmpegTranscoder::with_encoder(DetectedEncoder::Libx264)
        .transcode(req, Arc::new(|_| {}), CancellationToken::new())
        .await
        .unwrap();
    let out_probe = inspector
        .probe(&artifacts.tracks[0].file_path)
        .await
        .unwrap();
    assert_eq!(out_probe.pix_fmt.as_deref(), Some("yuv420p"));
}
