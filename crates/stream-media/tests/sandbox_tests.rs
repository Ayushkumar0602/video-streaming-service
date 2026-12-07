use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use stream_core::{
    built_in_profiles, AudioCodec, Codec, CoreError, EncodedTrack, MediaInspector, PackagingLayout,
};
use stream_media::process::{harden_ffmpeg_input_args, run_sandboxed_command, SubprocessLimits};
use stream_media::{
    build_audio_extract_args, build_concat_args, build_encoder_probe_args,
    build_ffmpeg_packager_args_with_encryption, build_gop_split_args, build_remux_copy_args,
    build_storyboard_args, build_thumbnail_args, build_video_ladder_args, compute_storyboard_plan,
    AbrPlan, DetectedEncoder, FfprobeInspector, PlannedRung,
};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

fn assert_whitelist_before_every_input(args: &[String], expected_whitelist: &str) {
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
        let has_expected = segment
            .windows(2)
            .any(|w| w[0] == "-protocol_whitelist" && w[1] == expected_whitelist);
        assert!(
            has_expected,
            "expected ['-protocol_whitelist', '{expected_whitelist}'] before '-i' at index {input_idx} in {args:?}"
        );
        assert!(
            !segment.iter().any(|a| a.contains("http") || a.contains("tcp") || a.contains("udp")),
            "protocol whitelist must not allow network protocols in {args:?}"
        );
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
        // Wait briefly until child writes pgid file, then cancel.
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

#[tokio::test]
async fn sandbox_caps_unbounded_single_line_output() {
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
    assert_eq!(output.stdout.len(), 64 * 1024);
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

    let cb_lens = seen_line_lens.lock().unwrap();
    for &len in cb_lens.iter() {
        assert!(
            len <= 8 * 1024,
            "stdout line callback must be capped at 8 KiB, got {len} bytes"
        );
    }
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
    assert_whitelist_before_every_input(&ladder_args, "file,pipe");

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
    assert_whitelist_before_every_input(&vaapi_ladder_args, "file,pipe");

    let probe_args = FfprobeInspector::build_probe_args(Path::new("/tmp/in.mp4"));
    assert_whitelist_before_every_input(&probe_args, "file,pipe");

    let concat_args = build_concat_args(
        Path::new("/tmp/chunks/concat_360p.txt"),
        Path::new("/tmp/out/video_360p.mp4"),
    );
    assert_whitelist_before_every_input(&concat_args, "file,pipe");

    let remux_args = build_remux_copy_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out"),
        "360p",
        true,
    );
    assert_whitelist_before_every_input(&remux_args, "file,pipe");

    let split_args = build_gop_split_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/chunks/chunk_%04d.mkv"),
        20,
    );
    assert_whitelist_before_every_input(&split_args, "file,pipe");

    let audio_args = build_audio_extract_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out/audio.m4a"),
        128,
    );
    assert_whitelist_before_every_input(&audio_args, "file,pipe");

    let thumb_args = build_thumbnail_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out/poster.jpg"),
        10.0,
    );
    assert_whitelist_before_every_input(&thumb_args, "file,pipe");

    let sb_plan = compute_storyboard_plan(10.0).unwrap();
    let sb_args = build_storyboard_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/out/sprite.jpg"),
        &sb_plan,
    );
    assert_whitelist_before_every_input(&sb_args, "file,pipe");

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
    assert_whitelist_before_every_input(&pkg_args, "file,pipe");

    let hw_probe_args = build_encoder_probe_args(DetectedEncoder::Libx264);
    assert_whitelist_before_every_input(&hw_probe_args, "file,pipe,lavfi");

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
        stderr_joined.contains("not on whitelist") || stderr_joined.contains("Invalid argument"),
        "expected protocol whitelist rejection in stderr, got: {stderr_joined}"
    );

    assert!(
        hit_rx.try_recv().is_err(),
        "ffprobe/ffmpeg must NOT open any TCP connection to {addr}"
    );
    accept_task.abort();
}
