use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use stream_core::{
    built_in_profiles, AccelMode, Codec, ConcatChunksRequest, ConcatRungSpec, CoreError,
    EncodedTrack, ManifestMode, MediaInspector, PackageRequest, Packager, PackagerMode,
    PackagingLayout, SplitChunksRequest, TranscodeEngine, TranscodeRequest,
};
use stream_media::{
    build_audio_extract_args, build_chunk_video_args, build_chunk_video_args_with_hw_options,
    build_direct_cmaf_concat_args, build_ffmpeg_args, concat_rungs_parallel_with, AbrPlan,
    AutoPackager, DetectedEncoder, FfmpegHlsFallbackPackager, FfmpegTranscoder, FfprobeInspector,
    PlannedRung, ShakaPackager, VideoTranscodeOptions, CONCAT_FORMAT_WHITELIST,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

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

fn parse_top_level_mp4_boxes(bytes: &[u8]) -> Vec<([u8; 4], usize, u64)> {
    let mut boxes = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= bytes.len() {
        let size32 =
            u32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]]);
        let kind = [
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ];
        let (header_len, box_size) = if size32 == 1 {
            if pos + 16 > bytes.len() {
                break;
            }
            let size64 = u64::from_be_bytes(bytes[pos + 8..pos + 16].try_into().unwrap());
            (16usize, size64)
        } else if size32 == 0 {
            (8usize, (bytes.len() - pos) as u64)
        } else {
            (8usize, u64::from(size32))
        };
        if box_size < header_len as u64 {
            break;
        }
        boxes.push((kind, pos, box_size));
        let Ok(step) = usize::try_from(box_size) else {
            break;
        };
        let Some(next) = pos.checked_add(step) else {
            break;
        };
        pos = next;
    }
    boxes
}

fn assert_moov_precedes_mdat(path: &Path) {
    let bytes = std::fs::read(path).expect("failed to read mp4/m4a for box inspection");
    let boxes = parse_top_level_mp4_boxes(&bytes);
    let moov_pos = boxes
        .iter()
        .find(|(kind, _, _)| kind == b"moov")
        .map(|(_, offset, _)| *offset)
        .unwrap_or_else(|| panic!("missing moov box in {}", path.display()));
    let mdat_pos = boxes
        .iter()
        .find(|(kind, _, _)| kind == b"mdat")
        .map(|(_, offset, _)| *offset)
        .unwrap_or_else(|| panic!("missing mdat box in {}", path.display()));
    assert!(
        moov_pos < mdat_pos,
        "expected moov ({moov_pos}) before first mdat ({mdat_pos}) in {}",
        path.display()
    );
}

#[test]
fn direct_cmaf_concat_args_omit_faststart_and_enforce_whitelists() {
    let args = build_direct_cmaf_concat_args(
        Path::new("/tmp/chunks/concat_720p.txt"),
        Path::new("/tmp/out/video_720p.mp4"),
    );
    assert!(!args.contains(&"+faststart".to_string()));
    assert!(args
        .windows(2)
        .any(|w| w[0] == "-movflags" && w[1] == "frag_keyframe+empty_moov+default_base_moof"));

    let joined = args.join(" ");
    assert!(joined.contains("-protocol_whitelist file,pipe"));
    assert!(joined.contains(&format!("-format_whitelist {CONCAT_FORMAT_WHITELIST}")));
    assert!(joined.contains("-f concat -safe 1 -i /tmp/chunks/concat_720p.txt"));
    assert!(joined.contains("-c copy"));
    assert!(joined.contains("/tmp/out/video_720p.mp4"));

    let audio_args = build_audio_extract_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out/audio.m4a"),
        128,
    );
    assert!(!audio_args.contains(&"+faststart".to_string()));
    assert!(audio_args
        .windows(2)
        .any(|w| w[0] == "-movflags" && w[1] == "frag_keyframe+empty_moov+default_base_moof"));
}

#[test]
fn chunk_video_args_omit_faststart_while_single_pass_retains_faststart() {
    let plan = sample_plan();

    let chunk_args = build_chunk_video_args(
        Path::new("/tmp/chunks/chunk_0000.mkv"),
        Path::new("/tmp/chunks/out_0000"),
        &plan,
        DetectedEncoder::Libx264,
    );
    assert!(!chunk_args.contains(&"+faststart".to_string()));
    assert!(!chunk_args.contains(&"-movflags".to_string()));

    let hw_chunk_args = build_chunk_video_args_with_hw_options(
        Path::new("/tmp/chunks/chunk_0000.mkv"),
        Path::new("/tmp/chunks/out_0000"),
        &plan,
        DetectedEncoder::Nvenc,
        VideoTranscodeOptions {
            preset: "veryfast",
            threads: 2,
            supports_hw_scale: true,
            tonemap_hdr: false,
        },
    );
    assert!(!hw_chunk_args.contains(&"+faststart".to_string()));
    assert!(!hw_chunk_args.contains(&"-movflags".to_string()));

    let single_pass = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out"),
        &plan,
        DetectedEncoder::Libx264,
    );
    assert!(single_pass.contains(&"-movflags".to_string()));
    assert!(single_pass.contains(&"+faststart".to_string()));
}

#[tokio::test]
async fn concat_rungs_parallel_preserves_order_bounds_concurrency_and_cancels_siblings() {
    let rungs: Vec<String> = (0..6).map(|i| format!("rung_{i}")).collect();
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    let outputs = concat_rungs_parallel_with(
        rungs.clone(),
        3,
        &CancellationToken::new(),
        |name, _task_cancel| {
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            async move {
                let cur = active.fetch_add(1, Ordering::AcqRel) + 1;
                peak.fetch_max(cur, Ordering::AcqRel);
                let idx: usize = name.strip_prefix("rung_").unwrap().parse().unwrap();
                // Reverse delay so later rungs finish before earlier ones.
                tokio::time::sleep(Duration::from_millis((6 - idx) as u64 * 4)).await;
                active.fetch_sub(1, Ordering::AcqRel);
                Ok(format!("out_{idx}"))
            }
        },
    )
    .await
    .unwrap();

    let observed_peak = peak.load(Ordering::Acquire);
    assert!(
        observed_peak > 1 && observed_peak <= 3,
        "expected bounded rung concat concurrency in 2..=3, got {observed_peak}"
    );
    assert_eq!(
        outputs,
        vec!["out_0", "out_1", "out_2", "out_3", "out_4", "out_5"]
    );

    // Pre-cancelled token must not invoke any worker.
    let pre_cancel = CancellationToken::new();
    pre_cancel.cancel();
    let invoked = Arc::new(AtomicUsize::new(0));
    let pre_err = concat_rungs_parallel_with(vec!["720p".to_string()], 2, &pre_cancel, |_, _| {
        let invoked = Arc::clone(&invoked);
        async move {
            invoked.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }
    })
    .await
    .unwrap_err();
    assert_eq!(pre_err, CoreError::Cancelled);
    assert_eq!(invoked.load(Ordering::Acquire), 0);

    // Sibling failure cancels other in-flight rungs cleanly.
    let sibling_cancelled = Arc::new(AtomicBool::new(false));
    let started = Arc::new(Notify::new());
    let err = concat_rungs_parallel_with(
        vec!["fast_fail".to_string(), "slow_sibling".to_string()],
        2,
        &CancellationToken::new(),
        |name, task_cancel| {
            let sibling_cancelled = Arc::clone(&sibling_cancelled);
            let started = Arc::clone(&started);
            async move {
                if name == "fast_fail" {
                    started.notified().await;
                    Err::<(), _>(CoreError::Media("concat failed".into()))
                } else {
                    started.notify_one();
                    task_cancel.cancelled().await;
                    sibling_cancelled.store(true, Ordering::Release);
                    Err(CoreError::Cancelled)
                }
            }
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CoreError::Media(ref msg) if msg == "concat failed"));
    assert!(sibling_cancelled.load(Ordering::Acquire));
}

#[tokio::test]
async fn concat_chunk_rungs_and_packagers_validate_inputs_before_spawning() {
    let dir = tempfile::tempdir().unwrap();
    let transcoder = FfmpegTranscoder::new();

    // Path traversal on second rung must reject before touching disk for first rung.
    let err = transcoder
        .concat_chunk_rungs(
            ConcatChunksRequest {
                video_id: "vid_invalid".to_string(),
                chunks_root_dir: dir.path().to_path_buf(),
                output_dir: dir.path().join("out"),
                include_audio: false,
                rungs: vec![
                    ConcatRungSpec {
                        profile_name: "360p".to_string(),
                        codec: Codec::H264,
                        width: 640,
                        height: 360,
                        bitrate_kbps: 800,
                        audio_kbps: None,
                        fps: Some(30),
                        fps_rational: Some((30, 1)),
                        chunk_rel_paths: vec![PathBuf::from("out_0000/video_360p.mp4")],
                    },
                    ConcatRungSpec {
                        profile_name: "../escape".to_string(),
                        codec: Codec::H264,
                        width: 1280,
                        height: 720,
                        bitrate_kbps: 2800,
                        audio_kbps: None,
                        fps: Some(30),
                        fps_rational: Some((30, 1)),
                        chunk_rel_paths: vec![PathBuf::from("out_0000/video_720p.mp4")],
                    },
                ],
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Validation(_)));
    assert!(!dir.path().join("concat_360p.txt").exists());

    // Packagers must reject URI/protocol schemes on track paths before executing binaries.
    let bad_req = PackageRequest {
        video_id: "vid_uri_bad".to_string(),
        tracks: vec![EncodedTrack {
            profile_name: "360p".to_string(),
            codec: Codec::H264,
            audio_codec: None,
            width: 640,
            height: 360,
            fps: Some(30.0),
            bitrate_kbps: 800,
            audio_kbps: None,
            file_path: PathBuf::from("http://169.254.169.254/latest/meta-data"),
            size_bytes: None,
        }],
        output_dir: dir.path().join("pkg_bad"),
        manifest_mode: ManifestMode::Vod,
        packager: PackagerMode::Ffmpeg,
        packaging_layout: PackagingLayout::MultiSegment,
        segment_duration_secs: 2,
        encryption: None,
    };

    let ffmpeg_err = FfmpegHlsFallbackPackager::new()
        .package(bad_req.clone(), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(ffmpeg_err, CoreError::Validation(_)));

    let shaka_err = ShakaPackager::new()
        .package(bad_req, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(shaka_err, CoreError::Validation(_)));

    // Symlink inside chunks_root_dir must be rejected before spawning concat ffmpeg.
    #[cfg(unix)]
    {
        let real_chunk = dir.path().join("real_chunk.mp4");
        std::fs::write(&real_chunk, b"dummy").unwrap();
        let sym_sub = dir.path().join("out_0000");
        std::fs::create_dir_all(&sym_sub).unwrap();
        let sym_chunk = sym_sub.join("video_360p.mp4");
        std::os::unix::fs::symlink(&real_chunk, &sym_chunk).unwrap();
        let sym_err = transcoder
            .concat_chunk_rungs(
                ConcatChunksRequest {
                    video_id: "vid_sym".to_string(),
                    chunks_root_dir: dir.path().to_path_buf(),
                    output_dir: dir.path().join("out_sym"),
                    include_audio: false,
                    rungs: vec![ConcatRungSpec {
                        profile_name: "360p".to_string(),
                        codec: Codec::H264,
                        width: 640,
                        height: 360,
                        bitrate_kbps: 800,
                        audio_kbps: None,
                        fps: Some(30),
                        fps_rational: Some((30, 1)),
                        chunk_rel_paths: vec![PathBuf::from("out_0000/video_360p.mp4")],
                    }],
                },
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(matches!(sym_err, CoreError::Validation(_)));
    }
}

#[tokio::test]
async fn live_split_parallel_chunk_direct_concat_and_cmaf_packaging_verified_by_ffprobe() {
    let dir = tempfile::tempdir().unwrap();
    let src_path = dir.path().join("source_6s.mp4");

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
        .arg(&src_path)
        .output()
        .await
        .unwrap();
    assert!(
        gen.status.success(),
        "ffmpeg fixture failed: {}",
        String::from_utf8_lossy(&gen.stderr)
    );

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&src_path).await.unwrap();
    let profiles = built_in_profiles();
    let transcoder = FfmpegTranscoder::new();

    // 1. Split source into GOP chunks and extract audio.m4a once.
    let split_dir = dir.path().join("split");
    let split = transcoder
        .split_source_chunks(
            SplitChunksRequest {
                video_id: "vid_direct_cmaf".to_string(),
                input_path: src_path,
                output_dir: split_dir.clone(),
                probe: probe.clone(),
                profiles: profiles.clone(),
                segment_duration_secs: 2,
                keyframe_interval_secs: 2,
                chunk_segment_secs: 2,
                chunk_max_parallel: 2,
                max_fps: None,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(split.chunk_paths.len() >= 2, "expected >= 2 GOP chunks");
    assert!(split.audio_path.as_ref().is_some_and(|p| p.is_file()));

    // 2. Transcode each GOP chunk (video-only, no +faststart).
    let chunks_root = dir.path().join("chunks_work");
    let mut chunk_rel_by_rung: Vec<Vec<PathBuf>> = vec![Vec::new(); split.planned_profiles.len()];
    let mut dims_by_rung: Vec<(u32, u32)> = vec![(0, 0); split.planned_profiles.len()];
    for (c_idx, chunk_path) in split.chunk_paths.iter().enumerate() {
        let chunk_out = chunks_root.join(format!("out_{c_idx:04}"));
        let chunk_probe = inspector.probe(chunk_path).await.unwrap();
        let artifacts = transcoder
            .transcode_chunk_video(
                TranscodeRequest {
                    video_id: "vid_direct_cmaf".to_string(),
                    input_path: chunk_path.clone(),
                    output_dir: chunk_out,
                    probe: chunk_probe,
                    profiles: split.planned_profiles.clone(),
                    accel: AccelMode::Cpu,
                    segment_duration_secs: 2,
                    keyframe_interval_secs: 2,
                    chunk_split_min_duration_secs: 0,
                    chunk_segment_secs: 0,
                    chunk_max_parallel: 1,
                    remux_if_compatible: false,
                    encode_preset: Some("ultrafast".to_string()),
                    ffmpeg_threads: 1,
                    max_fps: Some(split.target_fps),
                    encryption: None,
                },
                Arc::new(|_| {}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(artifacts.tracks.len(), split.planned_profiles.len());
        for (r_idx, track) in artifacts.tracks.iter().enumerate() {
            assert!(track.file_path.is_file());
            dims_by_rung[r_idx] = (track.width, track.height);
            chunk_rel_by_rung[r_idx].push(PathBuf::from(format!(
                "out_{c_idx:04}/video_{}.mp4",
                track.profile_name
            )));
        }
    }

    // 3. Parallel direct concat without +faststart into transcoded_dir.
    let transcoded_dir = dir.path().join("transcoded");
    tokio::fs::create_dir_all(&transcoded_dir).await.unwrap();
    if let Some(ref audio) = split.audio_path {
        tokio::fs::copy(audio, transcoded_dir.join("audio.m4a"))
            .await
            .unwrap();
    }

    let rung_specs: Vec<ConcatRungSpec> = split
        .planned_profiles
        .iter()
        .enumerate()
        .map(|(r_idx, profile)| ConcatRungSpec {
            profile_name: profile.name.clone(),
            codec: profile.codec,
            width: dims_by_rung[r_idx].0,
            height: dims_by_rung[r_idx].1,
            bitrate_kbps: profile.maxrate_kbps,
            audio_kbps: split.include_audio.then_some(profile.audio_kbps),
            fps: Some(split.target_fps),
            fps_rational: split.target_fps_rational,
            chunk_rel_paths: chunk_rel_by_rung[r_idx].clone(),
        })
        .collect();

    let stitched_tracks = transcoder
        .concat_chunk_rungs(
            ConcatChunksRequest {
                video_id: "vid_direct_cmaf".to_string(),
                chunks_root_dir: chunks_root,
                output_dir: transcoded_dir.clone(),
                include_audio: split.include_audio,
                rungs: rung_specs,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(stitched_tracks.len(), split.planned_profiles.len());
    assert_moov_precedes_mdat(&transcoded_dir.join("audio.m4a"));
    for (idx, profile) in split.planned_profiles.iter().enumerate() {
        assert_eq!(stitched_tracks[idx].profile_name, profile.name);
        assert!(stitched_tracks[idx].file_path.is_file());
        assert_moov_precedes_mdat(&stitched_tracks[idx].file_path);
    }

    // 4. Package stitched rungs directly into CMAF HLS via AutoPackager (FFmpeg fMP4 path).
    let cmaf_dir = dir.path().join("cmaf");
    let pkg_artifacts = AutoPackager::with_shaka_available(false)
        .package(
            PackageRequest {
                video_id: "vid_direct_cmaf".to_string(),
                tracks: stitched_tracks.clone(),
                output_dir: cmaf_dir.clone(),
                manifest_mode: ManifestMode::Vod,
                packager: PackagerMode::Auto,
                packaging_layout: PackagingLayout::MultiSegment,
                segment_duration_secs: 2,
                encryption: None,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(pkg_artifacts.hls_master_rel_path, "master.m3u8");
    let master_path = cmaf_dir.join("master.m3u8");
    assert!(master_path.is_file());

    // 5. Verify master.m3u8 and per-rung init.mp4 + seg_00000.m4s via ffprobe.
    let probe_master = tokio::process::Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-show_entries",
            "stream=codec_name,codec_type,width,height",
            "-of",
            "json",
        ])
        .arg(&master_path)
        .output()
        .await
        .unwrap();
    assert!(
        probe_master.status.success(),
        "ffprobe master.m3u8 failed: {}",
        String::from_utf8_lossy(&probe_master.stderr)
    );
    let master_json = String::from_utf8_lossy(&probe_master.stdout);
    assert!(
        master_json.contains("h264"),
        "master missing h264: {master_json}"
    );
    assert!(
        master_json.contains("aac"),
        "master missing aac: {master_json}"
    );

    for track in &stitched_tracks {
        let v_dir = cmaf_dir.join(format!("v_{}", track.profile_name));
        let init_mp4 = v_dir.join("init.mp4");
        let seg0 = v_dir.join("seg_00000.m4s");
        assert!(init_mp4.is_file(), "missing {}", init_mp4.display());
        assert!(seg0.is_file(), "missing {}", seg0.display());

        let combined = dir
            .path()
            .join(format!("combined_{}.mp4", track.profile_name));
        let mut bytes = tokio::fs::read(&init_mp4).await.unwrap();
        bytes.extend_from_slice(&tokio::fs::read(&seg0).await.unwrap());
        tokio::fs::write(&combined, bytes).await.unwrap();

        let probe_seg = tokio::process::Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name,width,height",
                "-of",
                "json",
            ])
            .arg(&combined)
            .output()
            .await
            .unwrap();
        assert!(
            probe_seg.status.success(),
            "ffprobe init+seg failed for {}: {}",
            track.profile_name,
            String::from_utf8_lossy(&probe_seg.stderr)
        );
        let seg_json = String::from_utf8_lossy(&probe_seg.stdout);
        assert!(seg_json.contains("h264"));
        assert!(seg_json.contains("aac"));
    }

    // 6. Also verify SingleFileByteRange layout succeeds directly on the zero-faststart concat output.
    let single_file_dir = dir.path().join("cmaf_single_file");
    AutoPackager::with_shaka_available(false)
        .package(
            PackageRequest {
                video_id: "vid_direct_cmaf_sf".to_string(),
                tracks: stitched_tracks.clone(),
                output_dir: single_file_dir.clone(),
                manifest_mode: ManifestMode::Vod,
                packager: PackagerMode::Auto,
                packaging_layout: PackagingLayout::SingleFileByteRange,
                segment_duration_secs: 2,
                encryption: None,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    for track in &stitched_tracks {
        let track_dir = single_file_dir.join(format!("v_{}", track.profile_name));
        let media_mp4 = track_dir.join("media.mp4");
        let playlist_m3u8 = track_dir.join("playlist.m3u8");
        assert!(media_mp4.is_file(), "missing {}", media_mp4.display());
        assert!(
            playlist_m3u8.is_file(),
            "missing {}",
            playlist_m3u8.display()
        );
        let playlist_text = tokio::fs::read_to_string(&playlist_m3u8).await.unwrap();
        assert!(
            playlist_text.contains("#EXT-X-MAP:URI=\"media.mp4\",BYTERANGE="),
            "expected #EXT-X-MAP in:\n{playlist_text}"
        );
        assert!(
            playlist_text.contains("#EXT-X-BYTERANGE:"),
            "expected #EXT-X-BYTERANGE in:\n{playlist_text}"
        );

        let probe_sf = tokio::process::Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name",
                "-of",
                "json",
            ])
            .arg(&media_mp4)
            .output()
            .await
            .unwrap();
        assert!(probe_sf.status.success());
        let sf_json = String::from_utf8_lossy(&probe_sf.stdout);
        assert!(sf_json.contains("h264"));
        assert!(sf_json.contains("aac"));

        let probe_pl = tokio::process::Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name,width,height",
                "-of",
                "json",
            ])
            .arg(&playlist_m3u8)
            .output()
            .await
            .unwrap();
        assert!(
            probe_pl.status.success(),
            "ffprobe SingleFileByteRange playlist failed for {}: {}",
            track.profile_name,
            String::from_utf8_lossy(&probe_pl.stderr)
        );
        let pl_json = String::from_utf8_lossy(&probe_pl.stdout);
        assert!(pl_json.contains("h264"), "playlist missing h264: {pl_json}");
        assert!(pl_json.contains("aac"), "playlist missing aac: {pl_json}");
    }
}

#[tokio::test]
#[ignore = "requires Shaka packager + ffmpeg/ffprobe installed locally"]
async fn live_shaka_packager_ingests_direct_cmaf_fmp4_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let src_path = dir.path().join("source_4s.mp4");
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
        .arg(&src_path)
        .output()
        .await
        .unwrap();
    assert!(gen.status.success());

    let inspector = FfprobeInspector::new();
    let probe = inspector.probe(&src_path).await.unwrap();
    let transcoder = FfmpegTranscoder::new();
    let split = transcoder
        .split_source_chunks(
            SplitChunksRequest {
                video_id: "vid_shaka_cmaf".to_string(),
                input_path: src_path,
                output_dir: dir.path().join("split"),
                probe,
                profiles: built_in_profiles(),
                segment_duration_secs: 2,
                keyframe_interval_secs: 2,
                chunk_segment_secs: 2,
                chunk_max_parallel: 2,
                max_fps: None,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();

    let chunks_root = dir.path().join("chunks_work");
    let mut rel_paths = Vec::new();
    let mut dims = (640, 360);
    for (idx, chunk) in split.chunk_paths.iter().enumerate() {
        let c_probe = inspector.probe(chunk).await.unwrap();
        let art = transcoder
            .transcode_chunk_video(
                TranscodeRequest {
                    video_id: "vid_shaka_cmaf".to_string(),
                    input_path: chunk.clone(),
                    output_dir: chunks_root.join(format!("out_{idx:04}")),
                    probe: c_probe,
                    profiles: split.planned_profiles.clone(),
                    accel: AccelMode::Cpu,
                    segment_duration_secs: 2,
                    keyframe_interval_secs: 2,
                    chunk_split_min_duration_secs: 0,
                    chunk_segment_secs: 0,
                    chunk_max_parallel: 1,
                    remux_if_compatible: false,
                    encode_preset: Some("ultrafast".to_string()),
                    ffmpeg_threads: 1,
                    max_fps: Some(split.target_fps),
                    encryption: None,
                },
                Arc::new(|_| {}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        dims = (art.tracks[0].width, art.tracks[0].height);
        rel_paths.push(PathBuf::from(format!(
            "out_{idx:04}/video_{}.mp4",
            art.tracks[0].profile_name
        )));
    }

    let transcoded_dir = dir.path().join("transcoded");
    tokio::fs::create_dir_all(&transcoded_dir).await.unwrap();
    tokio::fs::copy(
        split.audio_path.as_ref().unwrap(),
        transcoded_dir.join("audio.m4a"),
    )
    .await
    .unwrap();
    let p0 = &split.planned_profiles[0];
    let tracks = transcoder
        .concat_chunk_rungs(
            ConcatChunksRequest {
                video_id: "vid_shaka_cmaf".to_string(),
                chunks_root_dir: chunks_root,
                output_dir: transcoded_dir,
                include_audio: true,
                rungs: vec![ConcatRungSpec {
                    profile_name: p0.name.clone(),
                    codec: p0.codec,
                    width: dims.0,
                    height: dims.1,
                    bitrate_kbps: p0.maxrate_kbps,
                    audio_kbps: Some(p0.audio_kbps),
                    fps: Some(split.target_fps),
                    fps_rational: split.target_fps_rational,
                    chunk_rel_paths: rel_paths,
                }],
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();

    let cmaf_dir = dir.path().join("shaka_cmaf");
    let pkg = ShakaPackager::new()
        .package(
            PackageRequest {
                video_id: "vid_shaka_cmaf".to_string(),
                tracks,
                output_dir: cmaf_dir.clone(),
                manifest_mode: ManifestMode::Vod,
                packager: PackagerMode::Shaka,
                packaging_layout: PackagingLayout::MultiSegment,
                segment_duration_secs: 2,
                encryption: None,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(pkg.has_dash);
    assert!(cmaf_dir.join("master.m3u8").is_file());
    assert!(cmaf_dir.join("manifest.mpd").is_file());
}
