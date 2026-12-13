use stream_core::{built_in_profiles, AbrProfile, Codec, CoreError, MediaProbe, TranscoderConfig};
use stream_media::{AbrLadderPlanner, AbrPlan, PlannedRung};

fn test_probe(display_width: u32, display_height: u32, fps: f64, has_audio: bool) -> MediaProbe {
    MediaProbe {
        width: display_width,
        height: display_height,
        rotation_deg: 0,
        display_width,
        display_height,
        fps,
        duration_secs: 30.0,
        has_audio,
        video_codec: "h264".to_string(),
        audio_codec: has_audio.then(|| "aac".to_string()),
        pix_fmt: Some("yuv420p".to_string()),
    }
}

#[test]
fn planner_never_upscales_and_guarantees_lowest_rung_for_tiny_sources() {
    let probe = test_probe(1280, 720, 30.0, true);
    let plan: AbrPlan =
        AbrLadderPlanner::plan(&probe, &built_in_profiles(), &TranscoderConfig::default()).unwrap();
    let names: Vec<_> = plan.rungs.iter().map(|r| r.profile.name.as_str()).collect();
    assert_eq!(names, vec!["720p", "480p", "360p"]);
    assert_eq!(plan.rungs[0].target_width, 1280);
    assert_eq!(plan.rungs[0].target_height, 720);
    assert_eq!(plan.rungs[0].gop_frames, 60);
    assert!(plan.include_audio);
    assert_eq!(plan.target_fps, 30);
    assert_eq!(plan.segment_duration_secs, 2);

    for rung in &plan.rungs {
        assert!(rung.target_width <= probe.display_width);
        assert!(rung.target_height <= probe.display_height);
        assert_eq!(rung.target_width % 2, 0);
        assert_eq!(rung.target_height % 2, 0);
        assert!(rung.target_width >= 2 && rung.target_height >= 2);
    }

    // Tiny 240p source should still produce 1 clean rung at source cap rather than empty plan
    let tiny = test_probe(426, 240, 24.0, false);
    let tiny_plan =
        AbrLadderPlanner::plan(&tiny, &built_in_profiles(), &TranscoderConfig::default()).unwrap();
    assert_eq!(tiny_plan.rungs.len(), 1);
    assert!(!tiny_plan.include_audio);
    assert_eq!(tiny_plan.rungs[0].profile.name, "360p");
    assert_eq!(tiny_plan.rungs[0].target_width, 426);
    assert_eq!(tiny_plan.rungs[0].target_height, 240);
    assert_eq!(tiny_plan.rungs[0].target_height % 2, 0);
    assert_eq!(tiny_plan.target_fps, 24);
    assert_eq!(tiny_plan.rungs[0].gop_frames, 48);

    // Odd tiny source should round down to even dimensions without upscaling
    let odd_tiny = test_probe(427, 241, 24.0, false);
    let odd_tiny_plan = AbrLadderPlanner::plan(
        &odd_tiny,
        &built_in_profiles(),
        &TranscoderConfig::default(),
    )
    .unwrap();
    assert_eq!(odd_tiny_plan.rungs.len(), 1);
    assert_eq!(odd_tiny_plan.rungs[0].target_width, 426);
    assert_eq!(odd_tiny_plan.rungs[0].target_height, 240);
}

#[test]
fn planner_handles_portrait_and_odd_dimensions_with_even_outputs() {
    let portrait = test_probe(1081, 1921, 30.0, true);
    let plan = AbrLadderPlanner::plan(
        &portrait,
        &built_in_profiles(),
        &TranscoderConfig::default(),
    )
    .unwrap();
    let names: Vec<_> = plan.rungs.iter().map(|r| r.profile.name.as_str()).collect();
    assert_eq!(names, vec!["1080p", "720p", "480p", "360p"]);

    for rung in &plan.rungs {
        assert!(rung.target_width < rung.target_height);
        assert!(rung.target_width <= portrait.display_width);
        assert!(rung.target_height <= portrait.display_height);
        assert_eq!(rung.target_width % 2, 0);
        assert_eq!(rung.target_height % 2, 0);
        assert!(rung.target_width >= 2 && rung.target_height >= 2);
    }

    assert_eq!(plan.rungs[0].target_width, 1080);
    assert_eq!(plan.rungs[0].target_height, 1918);

    // Tiny portrait source caps at even source dimensions
    let tiny_portrait = test_probe(241, 427, 30.0, false);
    let tiny_plan = AbrLadderPlanner::plan(
        &tiny_portrait,
        &built_in_profiles(),
        &TranscoderConfig::default(),
    )
    .unwrap();
    assert_eq!(tiny_plan.rungs.len(), 1);
    assert_eq!(tiny_plan.rungs[0].target_width, 240);
    assert_eq!(tiny_plan.rungs[0].target_height, 426);
}

#[test]
fn planner_clamps_fps_handles_non_finite_and_computes_gop_from_params() {
    let low_fps = test_probe(1920, 1080, 10.0, true);
    let low_plan =
        AbrLadderPlanner::plan_from_params(&low_fps, &built_in_profiles(), 8, 4).unwrap();
    assert_eq!(low_plan.target_fps, 15);
    assert_eq!(low_plan.segment_duration_secs, 8);
    assert_eq!(low_plan.rungs[0].gop_frames, 60);

    let high_fps = test_probe(1920, 1080, 120.0, true);
    let high_plan =
        AbrLadderPlanner::plan_from_params(&high_fps, &built_in_profiles(), 6, 2).unwrap();
    assert_eq!(high_plan.target_fps, 60);
    assert_eq!(high_plan.rungs[0].gop_frames, 120);

    let nan_fps = test_probe(1920, 1080, f64::NAN, true);
    let nan_plan =
        AbrLadderPlanner::plan_from_params(&nan_fps, &built_in_profiles(), 6, 2).unwrap();
    assert_eq!(nan_plan.target_fps, 30);
    assert_eq!(nan_plan.rungs[0].gop_frames, 60);

    let inf_fps = test_probe(1920, 1080, f64::INFINITY, true);
    let inf_plan =
        AbrLadderPlanner::plan_from_params(&inf_fps, &built_in_profiles(), 6, 2).unwrap();
    assert_eq!(inf_plan.target_fps, 30);
}

#[test]
fn planner_sorts_descending_and_deduplicates_profiles() {
    let mut profiles = built_in_profiles();
    // Reverse order and inject duplicate name and duplicate max_height
    profiles.reverse();
    profiles.push(AbrProfile {
        name: "720p".to_string(),
        max_width: 1280,
        max_height: 720,
        crf: 22,
        maxrate_kbps: 2800,
        bufsize_kbps: 5600,
        audio_kbps: 128,
        codec: Codec::H264,
    });
    profiles.push(AbrProfile {
        name: "480p-alt".to_string(),
        max_width: 854,
        max_height: 480,
        crf: 23,
        maxrate_kbps: 1400,
        bufsize_kbps: 2800,
        audio_kbps: 128,
        codec: Codec::H264,
    });

    let probe = test_probe(1920, 1080, 29.97, true);
    let plan = AbrLadderPlanner::plan(&probe, &profiles, &TranscoderConfig::default()).unwrap();
    let heights: Vec<u32> = plan
        .rungs
        .iter()
        .map(|r: &PlannedRung| r.target_height)
        .collect();
    assert_eq!(heights, vec![1080, 720, 480, 360]);
}

#[test]
fn planner_validates_inputs_and_intervals() {
    let probe = test_probe(1280, 720, 30.0, true);
    let profiles = built_in_profiles();

    let empty_err = AbrLadderPlanner::plan(&probe, &[], &TranscoderConfig::default()).unwrap_err();
    assert!(matches!(empty_err, CoreError::Validation(_)));

    let zero_w = test_probe(0, 720, 30.0, true);
    assert!(matches!(
        AbrLadderPlanner::plan(&zero_w, &profiles, &TranscoderConfig::default()),
        Err(CoreError::Validation(_))
    ));

    let zero_h = test_probe(1280, 0, 30.0, true);
    assert!(matches!(
        AbrLadderPlanner::plan(&zero_h, &profiles, &TranscoderConfig::default()),
        Err(CoreError::Validation(_))
    ));

    assert!(matches!(
        AbrLadderPlanner::plan_from_params(&probe, &profiles, 0, 2),
        Err(CoreError::Validation(_))
    ));
    assert!(matches!(
        AbrLadderPlanner::plan_from_params(&probe, &profiles, 6, 0),
        Err(CoreError::Validation(_))
    ));
    assert!(matches!(
        AbrLadderPlanner::plan_from_params(&probe, &profiles, 5, 2),
        Err(CoreError::Validation(_))
    ));

    let bad_profile = vec![AbrProfile {
        name: "0p".to_string(),
        max_width: 0,
        max_height: 0,
        crf: 23,
        maxrate_kbps: 800,
        bufsize_kbps: 1600,
        audio_kbps: 128,
        codec: Codec::H264,
    }];
    assert!(matches!(
        AbrLadderPlanner::plan(&probe, &bad_profile, &TranscoderConfig::default()),
        Err(CoreError::Validation(_))
    ));
}

#[test]
fn planner_preserves_rational_ntsc_fps_accurately() {
    let profiles = built_in_profiles();
    for (fps, expected_rat, expected_str, expected_u32) in [
        (24000.0 / 1001.0, (24000, 1001), "24000/1001", 24),
        (23.976, (24000, 1001), "24000/1001", 24),
        (30000.0 / 1001.0, (30000, 1001), "30000/1001", 30),
        (29.97, (30000, 1001), "30000/1001", 30),
        (60000.0 / 1001.0, (60000, 1001), "60000/1001", 60),
        (59.94, (60000, 1001), "60000/1001", 60),
    ] {
        let probe = test_probe(1920, 1080, fps, true);
        let plan = AbrLadderPlanner::plan_from_params(&probe, &profiles, 4, 2).unwrap();
        assert_eq!(plan.target_fps, expected_u32);
        assert_eq!(plan.target_fps_rational, Some(expected_rat));
        assert_eq!(plan.ffmpeg_fps_arg(), expected_str);
        assert!((plan.effective_fps() - fps).abs() < 0.001);
    }

    // max_fps=30 must NOT truncate 29.97 -> 30, while capping 59.94 -> 30.
    let probe_2997 = test_probe(1920, 1080, 30000.0 / 1001.0, true);
    let plan_2997_capped =
        AbrLadderPlanner::plan_from_params_with_max_fps(&probe_2997, &profiles, 4, 2, Some(30))
            .unwrap();
    assert_eq!(plan_2997_capped.target_fps_rational, Some((30000, 1001)));
    assert_eq!(plan_2997_capped.ffmpeg_fps_arg(), "30000/1001");

    let probe_5994 = test_probe(1920, 1080, 60000.0 / 1001.0, true);
    let plan_5994_capped =
        AbrLadderPlanner::plan_from_params_with_max_fps(&probe_5994, &profiles, 4, 2, Some(30))
            .unwrap();
    assert_eq!(plan_5994_capped.target_fps_rational, Some((30, 1)));
    assert_eq!(plan_5994_capped.ffmpeg_fps_arg(), "30");
}
