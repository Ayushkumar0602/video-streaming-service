use std::path::{Path, PathBuf};
use std::time::Duration;

use stream_core::{
    built_in_profiles, AccelMode, AudioCodec, Codec, CoreError, EncodedTrack, MediaInspector,
    MediaProbe, PackagingLayout, ProgressSink, TranscodeEngine, TranscodeRequest,
};
use stream_media::process::{harden_ffmpeg_input_args, run_sandboxed_command, SubprocessLimits};
use stream_media::{
    build_audio_extract_args, build_concat_args, build_concat_list_content,
    build_encoder_probe_args, build_ffmpeg_packager_args_with_encryption, build_gop_split_args,
    build_remux_copy_args, build_storyboard_args, build_thumbnail_args, build_video_ladder_args,
    compute_storyboard_plan, AbrPlan, DetectedEncoder, FfmpegTranscoder, FfprobeInspector,
    PlannedRung, CONCAT_FORMAT_WHITELIST, USER_MEDIA_FORMAT_WHITELIST,
};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

fn assert_whitelists_before_every_input(
    args: &[String],
    expected_protocol_whitelist: &str,
    expected_format_whitelist: Option<&str>,
) {
    let input_positions: Vec<usize> = args
        .iter()
        .enumerate()
        .filter_map(|(idx, arg)| (arg == "-i").then_some(idx))
        .collect();
    assert!(
        !input_positions.is_empty(),
        "expected at least one '-i' in args: {args:?}"
    );

    let mut prev_end = 0usize;
    for input_idx in input_positions {
        let segment = &args[prev_end..input_idx];
        let has_proto = segment
            .windows(2)
            .any(|w| w[0] == "-protocol_whitelist" && w[1] == expected_protocol_whitelist);
        assert!(
            has_proto,
            "expected ['-protocol_whitelist', '{expected_protocol_whitelist}'] before '-i' at index {input_idx} in {args:?}"
        );
        assert!(
            !segment
                .iter()
                .any(|a| a.contains("http") || a.contains("tcp") || a.contains("udp")),
            "protocol whitelist must not allow network protocols in {args:?}"
        );

        if let Some(expected_fmt) = expected_format_whitelist {
            let has_fmt = segment
                .windows(2)
                .any(|w| w[0] == "-format_whitelist" && w[1] == expected_fmt);
            assert!(
                has_fmt,
                "expected ['-format_whitelist', '{expected_fmt}'] before '-i' at index {input_idx} in {args:?}"
            );
            let allowed_demuxers: Vec<&str> = expected_fmt.split(',').collect();
            for dangerous in ["hls", "dash", "rtp", "rtsp", "sdp", "tty", "image2"] {
                assert!(
                    !allowed_demuxers.contains(&dangerous),
                    "format whitelist must exclude '{dangerous}', got {expected_fmt}"
                );
            }
        }

        prev_end = input_idx + 2;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn sandbox_kills_entire_process_group_on_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let pgid_file = dir.path().join("pgid");
    let child_pid_file = dir.path().join("child_pid");

    let mut cmd = Command::new("sh");
    cmd.args([
        "-c",
        "echo $$ > \"$1\"; sleep 30 & echo $! > \"$2\"; wait",
        "_",
    ])
    .arg(&pgid_file)
    .arg(&child_pid_file);

    let limits = SubprocessLimits {
        timeout: Duration::from_millis(200),
        max_stdout_bytes: 64 * 1024,
        max_stderr_bytes: 64 * 1024,
        stderr_tail_lines: 30,
    };

    let err = run_sandboxed_command(cmd, limits, &CancellationToken::new(), None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, CoreError::Timeout(_)),
        "expected CoreError::Timeout, got {err:?}"
    );

    let pgid: libc::pid_t = std::fs::read_to_string(&pgid_file)
        .expect("pgid file should exist")
        .trim()
        .parse()
        .expect("pgid should parse as pid_t");
    let child_pid: libc::pid_t = std::fs::read_to_string(&child_pid_file)
        .expect("child pid file should exist")
        .trim()
        .parse()
        .expect("child pid should parse as pid_t");

    assert!(pgid > 0);
    assert!(child_pid > 0);

    // Entire process group (both `sh` and background `sleep 30`) must be dead.
    let pg_alive = unsafe { libc::killpg(pgid, 0) };
    assert_ne!(
        pg_alive, 0,
        "process group {pgid} must not still exist after timeout"
    );

    let child_alive = unsafe { libc::kill(child_pid, 0) };
    assert_ne!(
        child_alive, 0,
        "grandchild sleep process {child_pid} must not still exist after killpg"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn sandbox_kills_entire_process_group_on_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let pgid_file = dir.path().join("pgid");
    let child_pid_file = dir.path().join("child_pid");

    let mut cmd = Command::new("sh");
    cmd.args([
        "-c",
        "echo $$ > \"$1\"; sleep 30 & echo $! > \"$2\"; wait",
        "_",
    ])
    .arg(&pgid_file)
    .arg(&child_pid_file);

    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    let pgid_check = pgid_file.clone();
    tokio::spawn(async move {
        for _ in 0..50 {
            if pgid_check.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        trigger.cancel();
    });

    let limits = SubprocessLimits {
        timeout: Duration::from_secs(10),
        max_stdout_bytes: 64 * 1024,
        max_stderr_bytes: 64 * 1024,
        stderr_tail_lines: 30,
    };

    let err = run_sandboxed_command(cmd, limits, &cancel, None)
        .await
        .unwrap_err();
    assert_eq!(err, CoreError::Cancelled);

    let pgid: libc::pid_t = std::fs::read_to_string(&pgid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let pg_alive = unsafe { libc::killpg(pgid, 0) };
    assert_ne!(
        pg_alive, 0,
        "process group {pgid} must not still exist after cancel"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn sandbox_caps_unbounded_single_line_output() {
    use std::sync::{Arc, Mutex};

    // Emit 20 MiB without '\n' into both stdout and stderr.
    let mut cmd = Command::new("awk");
    cmd.arg(
        r#"BEGIN{s=sprintf("%08192d",0); gsub(/0/,"a",s); for(i=0;i<2560;i++){printf "%s",s; printf "%s",s > "/dev/stderr"}}"#,
    );

    let seen_line_lens = Arc::new(Mutex::new(Vec::<usize>::new()));
    let seen_clone = Arc::clone(&seen_line_lens);
    let callback: Box<dyn FnMut(&str) + Send> = Box::new(move |line: &str| {
        seen_clone.lock().unwrap().push(line.len());
    });

    let limits = SubprocessLimits {
        timeout: Duration::from_secs(10),
        max_stdout_bytes: 64 * 1024,
        max_stderr_bytes: 64 * 1024,
        stderr_tail_lines: 30,
    };

    let output = run_sandboxed_command(cmd, limits, &CancellationToken::new(), Some(callback))
        .await
        .expect("20 MiB single-line output must drain cleanly without hanging or OOM");

    assert!(output.status.success());
    assert!(
        output.stdout.is_empty(),
        "stdout Vec must not accumulate when on_stdout_line callback is supplied"
    );
    assert!(output.stdout_truncated);
    assert!(output.stderr_truncated);
    assert!(output.stderr_tail.len() <= 30);
    for line in &output.stderr_tail {
        assert!(
            line.len() <= 8 * 1024,
            "stderr line must be capped at 8 KiB, got {} bytes",
            line.len()
        );
    }

    {
        let cb_lens = seen_line_lens.lock().unwrap();
        for &len in cb_lens.iter() {
            assert!(
                len <= 8 * 1024,
                "stdout line callback must be capped at 8 KiB, got {len} bytes"
            );
        }
    }

    // Without a line callback, stdout accumulates up to max_stdout_bytes cleanly.
    let mut cmd_no_cb = Command::new("awk");
    cmd_no_cb
        .arg(r#"BEGIN{s=sprintf("%08192d",0); gsub(/0/,"a",s); for(i=0;i<16;i++) printf "%s",s}"#);
    let out_no_cb = run_sandboxed_command(cmd_no_cb, limits, &CancellationToken::new(), None)
        .await
        .unwrap();
    assert_eq!(out_no_cb.stdout.len(), 64 * 1024);
    assert!(out_no_cb.stdout_truncated);
}

#[cfg(unix)]
#[tokio::test]
async fn sandbox_stderr_tail_captures_final_lines_after_multi_megabyte_flood() {
    // Emit >2 MiB of stderr warning lines followed by FINAL_ERROR_MARKER, under max_stderr_bytes = 64 KiB.
    let mut cmd = Command::new("awk");
    cmd.arg(
        r#"BEGIN{for(i=0;i<30000;i++){printf "warning line %06d padding_to_make_each_line_around_80_bytes_0123456789\n", i > "/dev/stderr"} printf "FINAL_ERROR_MARKER\n" > "/dev/stderr"; exit 1}"#,
    );

    let limits = SubprocessLimits {
        timeout: Duration::from_secs(10),
        max_stdout_bytes: 64 * 1024,
        max_stderr_bytes: 64 * 1024,
        stderr_tail_lines: 30,
    };

    let output = run_sandboxed_command(cmd, limits, &CancellationToken::new(), None)
        .await
        .expect(">2 MiB stderr stream must drain and preserve tail cleanly");

    assert!(!output.status.success());
    assert!(output.stderr_truncated);
    assert_eq!(output.stderr_tail.len(), 30);
    assert_eq!(
        output.stderr_tail.last().map(String::as_str),
        Some("FINAL_ERROR_MARKER")
    );
}

#[test]
fn ffmpeg_input_args_enforce_file_pipe_whitelist() {
    let profiles = built_in_profiles();
    let plan = AbrPlan {
        rungs: vec![PlannedRung {
            profile: profiles[0].clone(),
            target_width: 640,
            target_height: 360,
            gop_frames: 60,
        }],
        target_fps: 30,
        target_fps_rational: None,
        max_fps: None,
        include_audio: true,
        segment_duration_secs: 2,
    };

    let ladder_args = build_video_ladder_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out"),
        &plan,
        DetectedEncoder::Libx264,
        true,
        false,
        true,
        "veryfast",
        0,
    );
    assert_whitelists_before_every_input(
        &ladder_args,
        "file,pipe",
        Some(USER_MEDIA_FORMAT_WHITELIST),
    );
    assert!(!USER_MEDIA_FORMAT_WHITELIST
        .split(',')
        .any(|f| f == "concat"));

    let vaapi_ladder_args = build_video_ladder_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out"),
        &plan,
        DetectedEncoder::Vaapi,
        true,
        false,
        true,
        "veryfast",
        0,
    );
    assert_whitelists_before_every_input(
        &vaapi_ladder_args,
        "file,pipe",
        Some(USER_MEDIA_FORMAT_WHITELIST),
    );

    let probe_args = FfprobeInspector::build_probe_args(Path::new("/tmp/in.mp4"));
    assert_whitelists_before_every_input(
        &probe_args,
        "file,pipe",
        Some(USER_MEDIA_FORMAT_WHITELIST),
    );

    let concat_args = build_concat_args(
        Path::new("/tmp/chunks/concat_360p.txt"),
        Path::new("/tmp/out/video_360p.mp4"),
    );
    assert_whitelists_before_every_input(&concat_args, "file,pipe", Some(CONCAT_FORMAT_WHITELIST));
    assert!(CONCAT_FORMAT_WHITELIST.split(',').any(|f| f == "concat"));

    let remux_args = build_remux_copy_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out"),
        "360p",
        true,
    );
    assert_whitelists_before_every_input(
        &remux_args,
        "file,pipe",
        Some(USER_MEDIA_FORMAT_WHITELIST),
    );

    let split_args = build_gop_split_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/chunks/chunk_%04d.mkv"),
        20,
    );
    assert_whitelists_before_every_input(
        &split_args,
        "file,pipe",
        Some(USER_MEDIA_FORMAT_WHITELIST),
    );

    let audio_args = build_audio_extract_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out/audio.m4a"),
        128,
    );
    assert_whitelists_before_every_input(
        &audio_args,
        "file,pipe",
        Some(USER_MEDIA_FORMAT_WHITELIST),
    );

    let thumb_args = build_thumbnail_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out/poster.jpg"),
        10.0,
    );
    assert_whitelists_before_every_input(
        &thumb_args,
        "file,pipe",
        Some(USER_MEDIA_FORMAT_WHITELIST),
    );

    let sb_plan = compute_storyboard_plan(10.0).unwrap();
    let sb_args = build_storyboard_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out/sprite.jpg"),
        &sb_plan,
    );
    assert_whitelists_before_every_input(&sb_args, "file,pipe", Some(USER_MEDIA_FORMAT_WHITELIST));

    let track = EncodedTrack {
        profile_name: "360p".to_string(),
        codec: Codec::H264,
        audio_codec: Some(AudioCodec::Aac),
        width: 640,
        height: 360,
        fps: Some(30.0),
        bitrate_kbps: 800,
        audio_kbps: Some(128),
        file_path: PathBuf::from("/tmp/out/video_360p.mp4"),
        size_bytes: Some(1024),
    };
    let pkg_args = build_ffmpeg_packager_args_with_encryption(
        &track,
        Some(Path::new("/tmp/out/audio.m4a")),
        Path::new("/tmp/cmaf"),
        2,
        PackagingLayout::SingleFileByteRange,
        None,
    );
    assert_whitelists_before_every_input(&pkg_args, "file,pipe", Some(USER_MEDIA_FORMAT_WHITELIST));

    let hw_probe_args = build_encoder_probe_args(DetectedEncoder::Libx264);
    assert_whitelists_before_every_input(&hw_probe_args, "file,pipe,lavfi", None);

    // Verify harden_ffmpeg_input_args is idempotent and handles multiple -i arguments.
    let mut raw = vec![
        "-hide_banner".to_string(),
        "-i".to_string(),
        "a.mp4".to_string(),
        "-i".to_string(),
        "b.m4a".to_string(),
        "out.mp4".to_string(),
    ];
    harden_ffmpeg_input_args(&mut raw);
    harden_ffmpeg_input_args(&mut raw);
    assert_eq!(
        raw,
        vec![
            "-hide_banner",
            "-protocol_whitelist",
            "file,pipe",
            "-i",
            "a.mp4",
            "-protocol_whitelist",
            "file,pipe",
            "-i",
            "b.m4a",
            "out.mp4",
        ]
    );
}

#[tokio::test]
async fn ffprobe_and_ffmpeg_reject_http_nested_playlists_before_socket_opens() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let (hit_tx, mut hit_rx) = tokio::sync::oneshot::channel::<()>();
    let accept_task = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 64];
            let _ = stream.read(&mut buf).await;
            let _ = hit_tx.send(());
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let m3u8_path = dir.path().join("evil.m3u8");
    std::fs::write(
        &m3u8_path,
        format!(
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:10\n#EXTINF:10.0,\nhttp://{addr}/ssrf.ts\n#EXT-X-ENDLIST\n"
        ),
    )
    .unwrap();

    let inspector = FfprobeInspector::new();
    let probe_err = inspector.probe(&m3u8_path).await.unwrap_err();
    assert!(matches!(probe_err, CoreError::Media(_)));

    let concat_list = dir.path().join("evil_concat.txt");
    std::fs::write(&concat_list, format!("file 'http://{addr}/ssrf.mp4'\n")).unwrap();
    let out_mp4 = dir.path().join("out.mp4");
    let concat_args = build_concat_args(&concat_list, &out_mp4);
    let mut cmd = Command::new("ffmpeg");
    cmd.args(&concat_args);
    let concat_err = run_sandboxed_command(
        cmd,
        SubprocessLimits::for_probe(Duration::from_secs(10)),
        &CancellationToken::new(),
        None,
    )
    .await
    .unwrap();
    assert!(!concat_err.status.success());
    let stderr_joined = concat_err.stderr_tail_joined();
    assert!(
        stderr_joined.contains("not on whitelist")
            || stderr_joined.contains("Invalid argument")
            || stderr_joined.contains("Unsafe file name")
            || stderr_joined.contains("Operation not permitted"),
        "expected concat safe-mode or protocol whitelist rejection in stderr, got: {stderr_joined}"
    );

    assert!(
        hit_rx.try_recv().is_err(),
        "ffprobe/ffmpeg must NOT open any TCP connection to {addr}"
    );
    accept_task.abort();
}

#[tokio::test]
async fn uri_scheme_and_disguised_playlist_inputs_are_rejected_without_opening_targets() {
    let inspector = FfprobeInspector::new();
    for bad_uri in [
        "file:///etc/passwd",
        "file:/etc/passwd",
        "http://127.0.0.1/video.mp4",
        "pipe:0",
        "concat:/etc/passwd",
    ] {
        let probe_err = inspector.probe(Path::new(bad_uri)).await.unwrap_err();
        assert!(
            matches!(probe_err, CoreError::Validation(_)),
            "expected CoreError::Validation for '{bad_uri}', got {probe_err:?}"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let base_probe = MediaProbe {
        width: 320,
        height: 240,
        rotation_deg: 0,
        display_width: 320,
        display_height: 240,
        fps: 25.0,
        duration_secs: 1.0,
        has_audio: false,
        video_codec: "h264".to_string(),
        audio_codec: None,
        pix_fmt: Some("yuv420p".to_string()),
    };

    let uri_req = TranscodeRequest {
        video_id: "vid_uri_reject".to_string(),
        input_path: PathBuf::from("file:///etc/passwd"),
        output_dir: dir.path().join("out_uri"),
        probe: base_probe.clone(),
        profiles: built_in_profiles(),
        accel: AccelMode::Cpu,
        segment_duration_secs: 2,
        keyframe_interval_secs: 2,
        chunk_split_min_duration_secs: 0,
        chunk_segment_secs: 20,
        chunk_max_parallel: 1,
        remux_if_compatible: false,
        encode_preset: None,
        ffmpeg_threads: 0,
        max_fps: None,
        encryption: None,
    };
    let progress: ProgressSink = std::sync::Arc::new(|_| {});
    let tx_uri_err = FfmpegTranscoder::new()
        .transcode(uri_req, progress.clone(), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(tx_uri_err, CoreError::Validation(_)),
        "expected CoreError::Validation for file:///etc/passwd transcode, got {tx_uri_err:?}"
    );

    assert!(matches!(
        build_concat_list_content(&[PathBuf::from("file:///etc/passwd")]),
        Err(CoreError::Validation(_))
    ));

    // Create a valid sibling MP4; disguised #EXTM3U / ffconcat `.mp4` files referencing it must
    // still fail without decoding or concatenating the sibling target.
    let target_mp4 = dir.path().join("sibling_target.mp4");
    let mut gen_cmd = Command::new("ffmpeg");
    gen_cmd.args([
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc=duration=1:size=320x240:rate=25",
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p",
    ]);
    gen_cmd.arg(&target_mp4);
    let gen_out = run_sandboxed_command(
        gen_cmd,
        SubprocessLimits::for_probe(Duration::from_secs(15)),
        &CancellationToken::new(),
        None,
    )
    .await
    .unwrap();
    assert!(gen_out.status.success(), "{}", gen_out.stderr_tail_joined());

    let disguised_hls = dir.path().join("disguised_hls.mp4");
    std::fs::write(
        &disguised_hls,
        format!(
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:10\n#EXTINF:1.0,\n{}\n#EXT-X-ENDLIST\n",
            target_mp4.display()
        ),
    )
    .unwrap();

    let disguised_concat = dir.path().join("disguised_concat.mp4");
    std::fs::write(
        &disguised_concat,
        format!("ffconcat version 1.0\nfile '{}'\n", target_mp4.display()),
    )
    .unwrap();

    for disguised in [&disguised_hls, &disguised_concat] {
        let probe_res = inspector.probe(disguised).await;
        assert!(
            matches!(probe_res, Err(CoreError::Media(_))),
            "disguised file '{}' must fail ffprobe without reading sibling target, got {probe_res:?}",
            disguised.display()
        );

        let tx_req = TranscodeRequest {
            video_id: "vid_disguised".to_string(),
            input_path: disguised.to_path_buf(),
            output_dir: dir.path().join("out_disguised"),
            probe: base_probe.clone(),
            profiles: built_in_profiles(),
            accel: AccelMode::Cpu,
            segment_duration_secs: 2,
            keyframe_interval_secs: 2,
            chunk_split_min_duration_secs: 0,
            chunk_segment_secs: 20,
            chunk_max_parallel: 1,
            remux_if_compatible: false,
            encode_preset: None,
            ffmpeg_threads: 0,
            max_fps: None,
            encryption: None,
        };
        let tx_res = FfmpegTranscoder::new()
            .transcode(tx_req, progress.clone(), CancellationToken::new())
            .await;
        assert!(
            matches!(tx_res, Err(CoreError::Media(_))),
            "disguised file '{}' must fail transcode without reading sibling target, got {tx_res:?}",
            disguised.display()
        );
    }
}
