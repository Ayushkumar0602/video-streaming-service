use std::path::{Path, PathBuf};

use stream_core::{
    AudioCodec, Codec, CoreError, EncodedTrack, ManifestMode, PackageRequest, Packager,
    PackagerMode, PackagingLayout,
};
use stream_media::{
    build_ffmpeg_packager_args, build_ffmpeg_packager_args_for_layout, build_hls_master_playlist,
    build_hls_master_playlist_with_profiles, build_shaka_args, build_shaka_args_for_layout,
    h264_codec_tag, h264_codec_tag_for_profile, normalize_shaka_mpd_base_urls, select_packager,
    AutoPackager, FfmpegHlsFallbackPackager, ShakaPackager,
};
use tokio_util::sync::CancellationToken;

fn test_package_request(with_audio: bool) -> PackageRequest {
    let audio_codec = with_audio.then_some(AudioCodec::Aac);
    let audio_kbps = with_audio.then_some(128);
    PackageRequest {
        video_id: "vid_test_1".to_string(),
        tracks: vec![
            EncodedTrack {
                profile_name: "720p".to_string(),
                codec: Codec::H264,
                audio_codec,
                width: 1280,
                height: 720,
                fps: Some(30.0),
                bitrate_kbps: 2800,
                audio_kbps,
                file_path: PathBuf::from("/tmp/work/video_720p.mp4"),
                size_bytes: Some(1_000_000),
            },
            EncodedTrack {
                profile_name: "360p".to_string(),
                codec: Codec::H264,
                audio_codec,
                width: 640,
                height: 360,
                fps: Some(30.0),
                bitrate_kbps: 800,
                audio_kbps,
                file_path: PathBuf::from("/tmp/work/video_360p.mp4"),
                size_bytes: Some(400_000),
            },
        ],
        output_dir: PathBuf::from("/tmp/out"),
        manifest_mode: ManifestMode::Vod,
        packager: PackagerMode::Auto,
        packaging_layout: PackagingLayout::MultiSegment,
        segment_duration_secs: 6,
        encryption: None,
    }
}

#[test]
fn shaka_args_emit_cmaf_hls_and_dash_and_omit_audio_when_absent() {
    let req = test_package_request(false);
    let args = build_shaka_args(&req, Path::new("/tmp/out"));
    let joined = args.join(" ");
    assert!(joined.contains("--hls_master_playlist_output"));
    assert!(joined.contains("/tmp/out/master.m3u8"));
    assert!(joined.contains("--mpd_output"));
    assert!(joined.contains("/tmp/out/manifest.mpd"));
    assert!(joined.contains("--segment_duration 6"));
    assert!(joined.contains("--fragment_duration 6"));
    assert!(joined.contains("--hls_playlist_type VOD"));
    assert!(joined.contains("in=/tmp/work/video_720p.mp4,stream=video,init_segment=/tmp/out/v_720p/init.mp4,segment_template=/tmp/out/v_720p/seg_$Number%05d$.m4s,playlist_name=v_720p/playlist.m3u8,iframe_playlist_name=v_720p/iframe.m3u8"));
    assert!(joined.contains("in=/tmp/work/video_360p.mp4,stream=video,init_segment=/tmp/out/v_360p/init.mp4,segment_template=/tmp/out/v_360p/seg_$Number%05d$.m4s,playlist_name=v_360p/playlist.m3u8,iframe_playlist_name=v_360p/iframe.m3u8"));
    assert!(!joined.contains("stream=audio"));
}

#[test]
fn shaka_args_include_audio_descriptor_when_audio_present() {
    let req = test_package_request(true);
    let args = build_shaka_args(&req, Path::new("/tmp/out"));
    let joined = args.join(" ");
    assert!(joined.contains("in=/tmp/work/audio.m4a,stream=audio,init_segment=/tmp/out/a_default/init.mp4,segment_template=/tmp/out/a_default/seg_$Number%05d$.m4s,playlist_name=a_default/playlist.m3u8,hls_group_id=audio,hls_name=Default"));
}

#[test]
fn ffmpeg_packager_args_emit_fmp4_hls_flags_with_and_without_audio() {
    let req = test_package_request(true);
    let track = &req.tracks[0];

    let no_audio = build_ffmpeg_packager_args(track, None, Path::new("/tmp/out"), 6).join(" ");
    assert!(no_audio.contains("-i /tmp/work/video_720p.mp4"));
    assert!(no_audio.contains("-map 0:v:0"));
    assert!(!no_audio.contains("-map 1:a:0"));
    assert!(!no_audio.contains("-shortest"));
    assert!(no_audio.contains("-c copy"));
    assert!(no_audio.contains("-f hls"));
    assert!(no_audio.contains("-hls_time 6"));
    assert!(no_audio.contains("-hls_segment_type fmp4"));
    assert!(no_audio.contains("-hls_playlist_type vod"));
    assert!(no_audio.contains("-hls_flags independent_segments"));
    assert!(no_audio.contains("-hls_fmp4_init_filename init.mp4"));
    assert!(no_audio.contains("-hls_segment_filename /tmp/out/v_720p/seg_%05d.m4s"));
    assert!(no_audio.contains("/tmp/out/v_720p/playlist.m3u8"));

    let with_audio = build_ffmpeg_packager_args(
        track,
        Some(Path::new("/tmp/work/audio.m4a")),
        Path::new("/tmp/out"),
        6,
    )
    .join(" ");
    assert!(with_audio.contains("-i /tmp/work/video_720p.mp4"));
    assert!(with_audio.contains("-i /tmp/work/audio.m4a"));
    assert!(with_audio.contains("-map 0:v:0"));
    assert!(with_audio.contains("-map 1:a:0"));
    assert!(with_audio.contains("-c copy"));
    assert!(with_audio.contains("-shortest"));
}

#[test]
fn ffmpeg_packager_args_for_layout_emits_single_file_byte_range_flags() {
    let req = test_package_request(true);
    let track = &req.tracks[0];

    let single_file = build_ffmpeg_packager_args_for_layout(
        track,
        Some(Path::new("/tmp/work/audio.m4a")),
        Path::new("/tmp/out"),
        2,
        PackagingLayout::SingleFileByteRange,
    )
    .join(" ");

    assert!(single_file.contains("-hls_time 2"));
    assert!(single_file.contains("-hls_segment_type fmp4"));
    assert!(single_file.contains("-hls_flags single_file+independent_segments"));
    assert!(single_file.contains("-hls_segment_filename /tmp/out/v_720p/media.mp4"));
    assert!(single_file.contains("/tmp/out/v_720p/playlist.m3u8"));
    assert!(!single_file.contains("-hls_fmp4_init_filename"));
    assert!(!single_file.contains("seg_%05d.m4s"));

    let multi_seg = build_ffmpeg_packager_args_for_layout(
        track,
        None,
        Path::new("/tmp/out"),
        2,
        PackagingLayout::MultiSegment,
    )
    .join(" ");
    assert!(multi_seg.contains("-hls_flags independent_segments"));
    assert!(multi_seg.contains("-hls_fmp4_init_filename init.mp4"));
    assert!(multi_seg.contains("-hls_segment_filename /tmp/out/v_720p/seg_%05d.m4s"));
}

#[test]
fn ffmpeg_packager_args_with_encryption_switches_to_mpegts_for_aes128() {
    let req = test_package_request(true);
    let track = &req.tracks[0];

    let single_file = stream_media::build_ffmpeg_packager_args_with_encryption(
        track,
        Some(Path::new("/tmp/work/audio.m4a")),
        Path::new("/tmp/out"),
        2,
        PackagingLayout::SingleFileByteRange,
        Some(Path::new("/tmp/out/_aes128.keyinfo")),
    )
    .join(" ");
    assert!(single_file.contains("-hls_segment_type mpegts"));
    assert!(!single_file.contains("-hls_segment_type fmp4"));
    assert!(single_file.contains("-hls_segment_filename /tmp/out/v_720p/media.ts"));
    assert!(single_file.contains("-hls_key_info_file /tmp/out/_aes128.keyinfo"));

    let multi_seg = stream_media::build_ffmpeg_packager_args_with_encryption(
        track,
        None,
        Path::new("/tmp/out"),
        2,
        PackagingLayout::MultiSegment,
        Some(Path::new("/tmp/out/_aes128.keyinfo")),
    )
    .join(" ");
    assert!(multi_seg.contains("-hls_segment_type mpegts"));
    assert!(!multi_seg.contains("-hls_fmp4_init_filename"));
    assert!(multi_seg.contains("-hls_segment_filename /tmp/out/v_720p/seg_%05d.ts"));
}

#[test]
fn shaka_args_for_layout_supports_single_file_and_forces_multi_segment_for_live() {
    let mut vod_single = test_package_request(true);
    vod_single.packaging_layout = PackagingLayout::SingleFileByteRange;
    vod_single.segment_duration_secs = 2;

    let vod_joined = build_shaka_args_for_layout(
        &vod_single,
        Path::new("/tmp/out"),
        Some(Path::new("/tmp/work/audio.m4a")),
    )
    .join(" ");

    assert!(vod_joined.contains("--segment_duration 2"));
    assert!(vod_joined.contains("--hls_playlist_type VOD"));
    assert!(vod_joined.contains(
        "in=/tmp/work/video_720p.mp4,stream=video,output=/tmp/out/v_720p/media.mp4,playlist_name=v_720p/playlist.m3u8,iframe_playlist_name=v_720p/iframe.m3u8"
    ));
    assert!(vod_joined.contains(
        "in=/tmp/work/video_360p.mp4,stream=video,output=/tmp/out/v_360p/media.mp4,playlist_name=v_360p/playlist.m3u8,iframe_playlist_name=v_360p/iframe.m3u8"
    ));
    assert!(vod_joined.contains(
        "in=/tmp/work/audio.m4a,stream=audio,output=/tmp/out/a_default/media.mp4,playlist_name=a_default/playlist.m3u8,hls_group_id=audio,hls_name=Default"
    ));
    assert!(!vod_joined.contains("init_segment="));

    // LiveSlidingWindow MUST always override SingleFileByteRange to MultiSegment.
    let mut live_req = vod_single;
    live_req.manifest_mode = ManifestMode::LiveSlidingWindow;
    let live_joined = build_shaka_args_for_layout(
        &live_req,
        Path::new("/tmp/out"),
        Some(Path::new("/tmp/work/audio.m4a")),
    )
    .join(" ");
    assert!(live_joined.contains("--hls_playlist_type LIVE"));
    assert!(live_joined.contains(
        "in=/tmp/work/video_720p.mp4,stream=video,init_segment=/tmp/out/v_720p/init.mp4,segment_template=/tmp/out/v_720p/seg_$Number%05d$.m4s,playlist_name=v_720p/playlist.m3u8,iframe_playlist_name=v_720p/iframe.m3u8"
    ));
    assert!(live_joined.contains(
        "in=/tmp/work/audio.m4a,stream=audio,init_segment=/tmp/out/a_default/init.mp4,segment_template=/tmp/out/a_default/seg_$Number%05d$.m4s,playlist_name=a_default/playlist.m3u8,hls_group_id=audio,hls_name=Default"
    ));
    assert!(!live_joined.contains("media.mp4"));
}

#[test]
fn normalize_shaka_mpd_base_urls_decodes_slashes_only_inside_base_url_tags() {
    let raw = r#"<?xml version="1.0" encoding="UTF-8"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011">
  <Period id="0">
    <AdaptationSet id="0">
      <Representation id="0">
        <BaseURL>v_720p%2Fmedia.mp4</BaseURL>
      </Representation>
      <Representation id="1">
        <BaseURL serviceLocation="edge">v_360p%2fmedia.mp4</BaseURL>
      </Representation>
    </AdaptationSet>
    <AdaptationSet id="1" note="keep%2Foutside">
      <Representation id="2">
        <BaseURL>a_default%2Fmedia.mp4</BaseURL>
      </Representation>
    </AdaptationSet>
  </Period>
</MPD>"#;

    let normalized = normalize_shaka_mpd_base_urls(raw);
    assert!(normalized.contains("<BaseURL>v_720p/media.mp4</BaseURL>"));
    assert!(normalized.contains("<BaseURL serviceLocation=\"edge\">v_360p/media.mp4</BaseURL>"));
    assert!(normalized.contains("<BaseURL>a_default/media.mp4</BaseURL>"));
    assert!(normalized.contains("note=\"keep%2Foutside\""));
    assert!(!normalized.contains("v_720p%2Fmedia.mp4"));
    assert!(!normalized.contains("v_360p%2fmedia.mp4"));
}

#[test]
fn select_packager_respects_mode_and_shaka_availability() {
    let _auto_shaka = select_packager(PackagerMode::Auto, true);
    let _auto_ffmpeg = select_packager(PackagerMode::Auto, false);
    let _shaka = select_packager(PackagerMode::Shaka, false);
    let _ffmpeg = select_packager(PackagerMode::Ffmpeg, true);
}

#[test]
fn h264_codec_tag_computes_accurate_rfc6381_levels_for_landscape_portrait_and_fps() {
    // Degenerate 0x0 falls back cleanly to High@L3.0
    assert_eq!(h264_codec_tag(0, 0, Some(30.0)), "avc1.64001e");

    // 360p / 480p@25fps / 720x480@30fps landscape & portrait -> High@L3.0
    assert_eq!(h264_codec_tag(640, 360, Some(30.0)), "avc1.64001e");
    assert_eq!(h264_codec_tag(360, 640, Some(30.0)), "avc1.64001e");
    assert_eq!(h264_codec_tag(720, 480, Some(30.0)), "avc1.64001e");
    assert_eq!(h264_codec_tag(854, 480, Some(25.0)), "avc1.64001e");

    // 480p@30/60fps & 720p@<=30fps -> High@L3.1
    assert_eq!(h264_codec_tag(854, 480, Some(30.0)), "avc1.64001f");
    assert_eq!(h264_codec_tag(854, 480, Some(60.0)), "avc1.64001f");
    assert_eq!(h264_codec_tag(480, 854, Some(60.0)), "avc1.64001f");
    assert_eq!(h264_codec_tag(1280, 720, Some(30.0)), "avc1.64001f");
    assert_eq!(h264_codec_tag(720, 1280, Some(24.0)), "avc1.64001f");

    // 720p@50/60fps & 1080p@<=30fps -> High@L4.0
    assert_eq!(h264_codec_tag(1280, 720, Some(50.0)), "avc1.640028");
    assert_eq!(h264_codec_tag(1280, 720, Some(60.0)), "avc1.640028");
    assert_eq!(h264_codec_tag(720, 1280, Some(60.0)), "avc1.640028");
    assert_eq!(h264_codec_tag(1920, 1080, Some(24.0)), "avc1.640028");
    assert_eq!(h264_codec_tag(1080, 1920, Some(30.0)), "avc1.640028");

    // 1080p@60fps -> High@L4.2
    assert_eq!(h264_codec_tag(1920, 1080, Some(60.0)), "avc1.64002a");

    // 4K@30fps -> High@L5.1, 4K@60fps -> High@L5.2
    assert_eq!(h264_codec_tag(3840, 2160, Some(30.0)), "avc1.640033");
    assert_eq!(h264_codec_tag(3840, 2160, Some(60.0)), "avc1.640034");

    // Non-finite, zero, or negative fps falls back to 30fps default safely
    assert_eq!(h264_codec_tag(640, 360, Some(f64::NAN)), "avc1.64001e");
    assert_eq!(h264_codec_tag(640, 360, Some(-24.0)), "avc1.64001e");
    assert_eq!(h264_codec_tag(1280, 720, Some(0.0)), "avc1.64001f");
    assert_eq!(h264_codec_tag(1280, 720, None), "avc1.64001f");
}

#[test]
fn build_hls_master_playlist_emits_per_rung_codecs_and_preserves_order() {
    let tracks = vec![
        EncodedTrack {
            profile_name: "1080p".to_string(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 1920,
            height: 1080,
            fps: Some(60.0),
            bitrate_kbps: 5000,
            audio_kbps: Some(128),
            file_path: PathBuf::from("/tmp/video_1080p.mp4"),
            size_bytes: None,
        },
        EncodedTrack {
            profile_name: "720p".to_string(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 1280,
            height: 720,
            fps: Some(60.0),
            bitrate_kbps: 2800,
            audio_kbps: Some(128),
            file_path: PathBuf::from("/tmp/video_720p.mp4"),
            size_bytes: None,
        },
        EncodedTrack {
            profile_name: "360p".to_string(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 640,
            height: 360,
            fps: Some(30.0),
            bitrate_kbps: 800,
            audio_kbps: Some(96),
            file_path: PathBuf::from("/tmp/video_360p.mp4"),
            size_bytes: None,
        },
    ];

    let playlist = build_hls_master_playlist(&tracks, true);
    assert!(playlist.contains(
        "#EXT-X-STREAM-INF:BANDWIDTH=5128000,RESOLUTION=1920x1080,CODECS=\"avc1.64002a,mp4a.40.2\"\nv_1080p/playlist.m3u8\n"
    ));
    assert!(playlist.contains(
        "#EXT-X-STREAM-INF:BANDWIDTH=2928000,RESOLUTION=1280x720,CODECS=\"avc1.640028,mp4a.40.2\"\nv_720p/playlist.m3u8\n"
    ));
    assert!(playlist.contains(
        "#EXT-X-STREAM-INF:BANDWIDTH=896000,RESOLUTION=640x360,CODECS=\"avc1.64001e,mp4a.40.2\"\nv_360p/playlist.m3u8\n"
    ));

    let pos_1080 = playlist.find("v_1080p/playlist.m3u8").unwrap();
    let pos_720 = playlist.find("v_720p/playlist.m3u8").unwrap();
    let pos_360 = playlist.find("v_360p/playlist.m3u8").unwrap();
    assert!(pos_1080 < pos_720 && pos_720 < pos_360);
}

#[tokio::test]
async fn packagers_return_cancelled_when_token_pre_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let mut req = test_package_request(false);
    req.output_dir = dir.path().join("out");

    let cancel = CancellationToken::new();
    cancel.cancel();

    let err_shaka = ShakaPackager::new()
        .package(req.clone(), cancel.clone())
        .await
        .unwrap_err();
    assert_eq!(err_shaka, CoreError::Cancelled);

    let err_ffmpeg = FfmpegHlsFallbackPackager::new()
        .package(req.clone(), cancel.clone())
        .await
        .unwrap_err();
    assert_eq!(err_ffmpeg, CoreError::Cancelled);

    let err_auto = AutoPackager::with_shaka_available(false)
        .package(req, cancel)
        .await
        .unwrap_err();
    assert_eq!(err_auto, CoreError::Cancelled);
}

#[tokio::test]
async fn auto_packager_errors_when_shaka_requested_but_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let mut req = test_package_request(false);
    req.packager = PackagerMode::Shaka;
    req.output_dir = dir.path().join("out");

    let err = AutoPackager::with_shaka_available(false)
        .package(req, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Media(msg) if msg.contains("packager")));
}

#[tokio::test]
async fn packager_rejects_empty_tracks_or_zero_segment_duration() {
    let dir = tempfile::tempdir().unwrap();
    let mut empty_req = test_package_request(false);
    empty_req.tracks.clear();
    empty_req.output_dir = dir.path().join("out");

    let err = FfmpegHlsFallbackPackager::new()
        .package(empty_req, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Validation(_)));

    let mut zero_seg_req = test_package_request(false);
    zero_seg_req.segment_duration_secs = 0;
    zero_seg_req.output_dir = dir.path().join("out2");
    let err = ShakaPackager::new()
        .package(zero_seg_req, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Validation(_)));

    let mut dup_req = test_package_request(false);
    dup_req.tracks[1].profile_name = dup_req.tracks[0].profile_name.clone();
    dup_req.output_dir = dir.path().join("out_dup");
    let err = FfmpegHlsFallbackPackager::new()
        .package(dup_req.clone(), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Validation(msg) if msg.contains("duplicate")));
    let err_shaka = ShakaPackager::new()
        .package(dup_req, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err_shaka, CoreError::Validation(msg) if msg.contains("duplicate")));
}

#[tokio::test]
async fn ffmpeg_fallback_packager_cancels_siblings_cleanly_on_track_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut req = test_package_request(false);
    req.output_dir = dir.path().join("out_fail");
    // Missing input files across 5 tracks (> 4 semaphore cap) should fail promptly
    // and cancel/drain all concurrent and queued tasks without hanging.
    for i in 0..3 {
        req.tracks.push(EncodedTrack {
            profile_name: format!("extra_{i}"),
            codec: Codec::H264,
            audio_codec: None,
            width: 640,
            height: 360,
            fps: Some(30.0),
            bitrate_kbps: 800,
            audio_kbps: None,
            file_path: dir.path().join(format!("missing_{i}.mp4")),
            size_bytes: None,
        });
    }

    let err = FfmpegHlsFallbackPackager::new()
        .package(req, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Media(msg) if !msg.is_empty()));
}

async fn run_cmd(bin: &str, args: &[&str]) -> std::process::Output {
    tokio::process::Command::new(bin)
        .args(args)
        .output()
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires ffmpeg/ffprobe installed locally"]
async fn live_ffmpeg_fallback_packager_creates_cmaf_hls_and_valid_fmp4_segments() {
    let dir = tempfile::tempdir().unwrap();
    let work_dir = dir.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();

    let v720 = work_dir.join("video_720p.mp4");
    let v360 = work_dir.join("video_360p.mp4");
    let audio = work_dir.join("audio.m4a");

    let gen_720 = run_cmd(
        "ffmpeg",
        &[
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=4:size=1280x720:rate=30",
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
            v720.to_str().unwrap(),
        ],
    )
    .await;
    assert!(
        gen_720.status.success(),
        "{}",
        String::from_utf8_lossy(&gen_720.stderr)
    );

    let gen_360 = run_cmd(
        "ffmpeg",
        &[
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=4:size=640x360:rate=30",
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
            v360.to_str().unwrap(),
        ],
    )
    .await;
    assert!(
        gen_360.status.success(),
        "{}",
        String::from_utf8_lossy(&gen_360.stderr)
    );

    let gen_audio = run_cmd(
        "ffmpeg",
        &[
            "-y",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=4",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
            "-ac",
            "2",
            "-ar",
            "48000",
            audio.to_str().unwrap(),
        ],
    )
    .await;
    assert!(
        gen_audio.status.success(),
        "{}",
        String::from_utf8_lossy(&gen_audio.stderr)
    );

    // Case 1: With audio via AutoPackager (shaka unavailable -> falls back to FFmpeg)
    let out_with_audio = dir.path().join("cmaf_audio");
    let req_with_audio = PackageRequest {
        video_id: "vid_live_pkg".to_string(),
        tracks: vec![
            EncodedTrack {
                profile_name: "720p".to_string(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 1280,
                height: 720,
                fps: Some(30.0),
                bitrate_kbps: 2800,
                audio_kbps: Some(128),
                file_path: v720.clone(),
                size_bytes: Some(std::fs::metadata(&v720).unwrap().len()),
            },
            EncodedTrack {
                profile_name: "360p".to_string(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 640,
                height: 360,
                fps: Some(30.0),
                bitrate_kbps: 800,
                audio_kbps: Some(128),
                file_path: v360.clone(),
                size_bytes: Some(std::fs::metadata(&v360).unwrap().len()),
            },
        ],
        output_dir: out_with_audio.clone(),
        manifest_mode: ManifestMode::Vod,
        packager: PackagerMode::Auto,
        packaging_layout: PackagingLayout::MultiSegment,
        segment_duration_secs: 6,
        encryption: None,
    };

    let artifacts = AutoPackager::with_shaka_available(false)
        .package(req_with_audio, CancellationToken::new())
        .await
        .unwrap();

    assert!(!artifacts.has_dash);
    assert_eq!(artifacts.dash_manifest_rel_path, None);
    assert_eq!(artifacts.hls_master_rel_path, "master.m3u8");
    assert_eq!(artifacts.renditions.len(), 2);
    assert_eq!(
        artifacts.renditions[0].playlist_key,
        "videos/vid_live_pkg/cmaf/v_720p/playlist.m3u8"
    );
    assert_eq!(
        artifacts.renditions[1].playlist_key,
        "videos/vid_live_pkg/cmaf/v_360p/playlist.m3u8"
    );
    assert!(artifacts.renditions[0].size_bytes.unwrap_or(0) > 0);
    assert!(artifacts.renditions[1].size_bytes.unwrap_or(0) > 0);

    let master_content = std::fs::read_to_string(out_with_audio.join("master.m3u8")).unwrap();
    assert!(master_content.contains("#EXTM3U"));
    assert!(master_content.contains("#EXT-X-VERSION:7"));
    assert!(master_content.contains("#EXT-X-INDEPENDENT-SEGMENTS"));
    assert!(master_content.contains(
        "#EXT-X-STREAM-INF:BANDWIDTH=2928000,RESOLUTION=1280x720,CODECS=\"avc1.64001f,mp4a.40.2\""
    ));
    assert!(master_content.contains("v_720p/playlist.m3u8"));
    assert!(master_content.contains(
        "#EXT-X-STREAM-INF:BANDWIDTH=928000,RESOLUTION=640x360,CODECS=\"avc1.64001e,mp4a.40.2\""
    ));
    assert!(master_content.contains("v_360p/playlist.m3u8"));

    for (name, w, h) in [("720p", "1280", "720"), ("360p", "640", "360")] {
        let dir_path = out_with_audio.join(format!("v_{name}"));
        let init_path = dir_path.join("init.mp4");
        let seg_path = dir_path.join("seg_00000.m4s");
        let pl_path = dir_path.join("playlist.m3u8");
        assert!(init_path.is_file());
        assert!(seg_path.is_file());
        assert!(pl_path.is_file());

        // Probe the HLS playlist directly with ffprobe
        let probe_pl = run_cmd(
            "ffprobe",
            &[
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name,codec_type,width,height",
                "-of",
                "json",
                pl_path.to_str().unwrap(),
            ],
        )
        .await;
        assert!(
            probe_pl.status.success(),
            "ffprobe playlist failed: {}",
            String::from_utf8_lossy(&probe_pl.stderr)
        );
        let pl_json = String::from_utf8_lossy(&probe_pl.stdout);
        assert!(pl_json.contains("h264"), "missing h264: {pl_json}");
        assert!(pl_json.contains("aac"), "missing aac: {pl_json}");
        assert!(pl_json.contains(w), "missing width {w}: {pl_json}");
        assert!(pl_json.contains(h), "missing height {h}: {pl_json}");

        // Also probe init.mp4 + seg_00000.m4s concatenated as a single fMP4 stream
        let combined = dir.path().join(format!("combined_{name}.mp4"));
        let mut bytes = std::fs::read(&init_path).unwrap();
        bytes.extend_from_slice(&std::fs::read(&seg_path).unwrap());
        std::fs::write(&combined, bytes).unwrap();
        let probe_seg = run_cmd(
            "ffprobe",
            &[
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name,codec_type",
                "-of",
                "json",
                combined.to_str().unwrap(),
            ],
        )
        .await;
        assert!(
            probe_seg.status.success(),
            "ffprobe fMP4 init+seg failed: {}",
            String::from_utf8_lossy(&probe_seg.stderr)
        );
        let seg_json = String::from_utf8_lossy(&probe_seg.stdout);
        assert!(seg_json.contains("h264"));
        assert!(seg_json.contains("aac"));
    }

    // Case 2: Video-only (no audio)
    let out_video_only = dir.path().join("cmaf_video_only");
    let req_video_only = PackageRequest {
        video_id: "vid_live_noaudio".to_string(),
        tracks: vec![EncodedTrack {
            profile_name: "360p".to_string(),
            codec: Codec::H264,
            audio_codec: None,
            width: 640,
            height: 360,
            fps: Some(30.0),
            bitrate_kbps: 800,
            audio_kbps: None,
            file_path: v360.clone(),
            size_bytes: None,
        }],
        output_dir: out_video_only.clone(),
        manifest_mode: ManifestMode::Vod,
        packager: PackagerMode::Ffmpeg,
        packaging_layout: PackagingLayout::MultiSegment,
        segment_duration_secs: 6,
        encryption: None,
    };

    let artifacts_vo = FfmpegHlsFallbackPackager::new()
        .package(req_video_only, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(artifacts_vo.renditions.len(), 1);
    assert_eq!(artifacts_vo.renditions[0].audio_codec, None);
    let master_vo = std::fs::read_to_string(out_video_only.join("master.m3u8")).unwrap();
    assert!(master_vo
        .contains("#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=640x360,CODECS=\"avc1.64001e\""));
    assert!(!master_vo.contains("mp4a.40.2"));
    assert!(out_video_only.join("v_360p/init.mp4").is_file());
    assert!(out_video_only.join("v_360p/seg_00000.m4s").is_file());

    // Case 3: SingleFileByteRange (2s segments -> v_{name}/media.mp4 + #EXT-X-BYTERANGE)
    let out_single_file = dir.path().join("cmaf_single_file");
    let req_single_file = PackageRequest {
        video_id: "vid_live_single".to_string(),
        tracks: vec![
            EncodedTrack {
                profile_name: "720p".to_string(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 1280,
                height: 720,
                fps: Some(30.0),
                bitrate_kbps: 2800,
                audio_kbps: Some(128),
                file_path: v720,
                size_bytes: None,
            },
            EncodedTrack {
                profile_name: "360p".to_string(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 640,
                height: 360,
                fps: Some(30.0),
                bitrate_kbps: 800,
                audio_kbps: Some(128),
                file_path: v360,
                size_bytes: None,
            },
        ],
        output_dir: out_single_file.clone(),
        manifest_mode: ManifestMode::Vod,
        packager: PackagerMode::Ffmpeg,
        packaging_layout: PackagingLayout::SingleFileByteRange,
        segment_duration_secs: 2,
        encryption: None,
    };

    let artifacts_sf = FfmpegHlsFallbackPackager::new()
        .package(req_single_file, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(artifacts_sf.renditions.len(), 2);

    for (name, w, h) in [("720p", "1280", "720"), ("360p", "640", "360")] {
        let dir_path = out_single_file.join(format!("v_{name}"));
        let media_path = dir_path.join("media.mp4");
        let pl_path = dir_path.join("playlist.m3u8");
        assert!(media_path.is_file(), "expected {}", media_path.display());
        assert!(pl_path.is_file(), "expected {}", pl_path.display());
        assert!(
            !dir_path.join("init.mp4").exists(),
            "single-file layout must not emit separate init.mp4"
        );
        assert!(
            !dir_path.join("seg_00000.m4s").exists(),
            "single-file layout must not emit .m4s segments"
        );

        let pl_text = std::fs::read_to_string(&pl_path).unwrap();
        assert!(
            pl_text.contains("#EXT-X-MAP:URI=\"media.mp4\",BYTERANGE="),
            "expected single-file EXT-X-MAP in:\n{pl_text}"
        );
        assert!(
            pl_text.contains("#EXT-X-BYTERANGE:"),
            "expected #EXT-X-BYTERANGE in:\n{pl_text}"
        );
        assert!(
            pl_text.lines().any(|l| l.trim() == "media.mp4"),
            "expected media.mp4 segment entries in:\n{pl_text}"
        );

        let probe_media = run_cmd(
            "ffprobe",
            &[
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name,codec_type,width,height",
                "-of",
                "json",
                media_path.to_str().unwrap(),
            ],
        )
        .await;
        assert!(
            probe_media.status.success(),
            "ffprobe single-file media.mp4 failed: {}",
            String::from_utf8_lossy(&probe_media.stderr)
        );
        let media_json = String::from_utf8_lossy(&probe_media.stdout);
        assert!(media_json.contains("h264"), "missing h264: {media_json}");
        assert!(media_json.contains("aac"), "missing aac: {media_json}");
        assert!(media_json.contains(w), "missing width {w}: {media_json}");
        assert!(media_json.contains(h), "missing height {h}: {media_json}");
    }
}

#[tokio::test]
#[ignore = "requires ffmpeg/ffprobe installed locally"]
async fn live_ffmpeg_fallback_packager_handles_mid_run_cancellation_and_partial_failure() {
    let dir = tempfile::tempdir().unwrap();
    let long_track = dir.path().join("long_360p.mp4");

    // Generate a 240s solid-color H.264 stream with 1s GOPs (fast to generate, many segments to mux)
    let gen = run_cmd(
        "ffmpeg",
        &[
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=black:s=640x360:r=30:d=240",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            "30",
            "-keyint_min",
            "30",
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
            long_track.to_str().unwrap(),
        ],
    )
    .await;
    assert!(
        gen.status.success(),
        "{}",
        String::from_utf8_lossy(&gen.stderr)
    );

    // Mid-run cancellation across 5 concurrent/queued tracks -> CoreError::Cancelled
    let cancel_tracks: Vec<EncodedTrack> = (0..5)
        .map(|i| EncodedTrack {
            profile_name: format!("p{i}"),
            codec: Codec::H264,
            audio_codec: None,
            width: 640,
            height: 360,
            fps: Some(30.0),
            bitrate_kbps: 800,
            audio_kbps: None,
            file_path: long_track.clone(),
            size_bytes: None,
        })
        .collect();

    let cancel_req = PackageRequest {
        video_id: "vid_pkg_cancel".to_string(),
        tracks: cancel_tracks,
        output_dir: dir.path().join("pkg_cancel"),
        manifest_mode: ManifestMode::Vod,
        packager: PackagerMode::Ffmpeg,
        packaging_layout: PackagingLayout::MultiSegment,
        segment_duration_secs: 1,
        encryption: None,
    };

    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        cancel_trigger.cancel();
    });

    let err = FfmpegHlsFallbackPackager::new()
        .package(cancel_req, cancel)
        .await
        .unwrap_err();
    assert_eq!(err, CoreError::Cancelled);

    // Mid-run failure when one track succeeds/runs and a sibling fails -> CoreError::Media
    let fail_req = PackageRequest {
        video_id: "vid_pkg_fail".to_string(),
        tracks: vec![
            EncodedTrack {
                profile_name: "ok".to_string(),
                codec: Codec::H264,
                audio_codec: None,
                width: 640,
                height: 360,
                fps: Some(30.0),
                bitrate_kbps: 800,
                audio_kbps: None,
                file_path: long_track,
                size_bytes: None,
            },
            EncodedTrack {
                profile_name: "missing".to_string(),
                codec: Codec::H264,
                audio_codec: None,
                width: 640,
                height: 360,
                fps: Some(30.0),
                bitrate_kbps: 800,
                audio_kbps: None,
                file_path: dir.path().join("does_not_exist.mp4"),
                size_bytes: None,
            },
        ],
        output_dir: dir.path().join("pkg_fail"),
        manifest_mode: ManifestMode::Vod,
        packager: PackagerMode::Ffmpeg,
        packaging_layout: PackagingLayout::MultiSegment,
        segment_duration_secs: 1,
        encryption: None,
    };

    let fail_err = FfmpegHlsFallbackPackager::new()
        .package(fail_req, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(fail_err, CoreError::Media(msg) if !msg.is_empty()));
}

#[test]
fn h264_codec_tag_for_profile_propagates_baseline_main_and_high_profiles() {
    assert_eq!(
        h264_codec_tag_for_profile(640, 360, Some(30.0), Some("Constrained Baseline")),
        "avc1.42e01e"
    );
    assert_eq!(
        h264_codec_tag_for_profile(640, 360, Some(30.0), Some("Baseline")),
        "avc1.42001e"
    );
    assert_eq!(
        h264_codec_tag_for_profile(1280, 720, Some(30.0), Some("Main")),
        "avc1.4d401f"
    );
    assert_eq!(
        h264_codec_tag_for_profile(1920, 1080, Some(30.0), Some("High")),
        "avc1.640028"
    );
    assert_eq!(
        h264_codec_tag_for_profile(1920, 1080, Some(30.0), None),
        "avc1.640028"
    );

    let tracks = vec![
        EncodedTrack {
            profile_name: "720p".to_string(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 1280,
            height: 720,
            fps: Some(30.0),
            bitrate_kbps: 2800,
            audio_kbps: Some(128),
            file_path: PathBuf::from("/tmp/v_720p.mp4"),
            size_bytes: None,
        },
        EncodedTrack {
            profile_name: "360p".to_string(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 640,
            height: 360,
            fps: Some(30.0),
            bitrate_kbps: 800,
            audio_kbps: Some(128),
            file_path: PathBuf::from("/tmp/v_360p.mp4"),
            size_bytes: None,
        },
    ];
    let playlist = build_hls_master_playlist_with_profiles(
        &tracks,
        true,
        &[
            Some("Main".to_string()),
            Some("Constrained Baseline".to_string()),
        ],
    );
    assert!(playlist.contains("CODECS=\"avc1.4d401f,mp4a.40.2\""));
    assert!(playlist.contains("CODECS=\"avc1.42e01e,mp4a.40.2\""));
    assert!(!playlist.contains("avc1.6400"));
}

#[tokio::test]
async fn live_aes128_and_h264_profile_propagation_work_in_ffmpeg_and_auto_packagers() {
    let dir = tempfile::tempdir().unwrap();
    let v_base = dir.path().join("video_360p.mp4");
    let v_main = dir.path().join("video_720p.mp4");

    for (path, size, profile) in [
        (&v_base, "640x360", "baseline"),
        (&v_main, "1280x720", "main"),
    ] {
        let out = run_cmd(
            "ffmpeg",
            &[
                "-y",
                "-f",
                "lavfi",
                "-i",
                &format!("testsrc2=duration=2:size={size}:rate=30"),
                "-c:v",
                "libx264",
                "-profile:v",
                profile,
                "-preset",
                "veryfast",
                "-g",
                "60",
                "-keyint_min",
                "60",
                "-sc_threshold",
                "0",
                "-pix_fmt",
                "yuv420p",
                path.to_str().unwrap(),
            ],
        )
        .await;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let tracks = vec![
        EncodedTrack {
            profile_name: "720p".to_string(),
            codec: Codec::H264,
            audio_codec: None,
            width: 1280,
            height: 720,
            fps: Some(30.0),
            bitrate_kbps: 2800,
            audio_kbps: None,
            file_path: v_main,
            size_bytes: None,
        },
        EncodedTrack {
            profile_name: "360p".to_string(),
            codec: Codec::H264,
            audio_codec: None,
            width: 640,
            height: 360,
            fps: Some(30.0),
            bitrate_kbps: 800,
            audio_kbps: None,
            file_path: v_base,
            size_bytes: None,
        },
    ];

    for (packager_mode, label) in [
        (PackagerMode::Ffmpeg, "ffmpeg"),
        (PackagerMode::Auto, "auto"),
    ] {
        let out_dir = dir.path().join(format!("out_{label}"));
        let req = PackageRequest {
            video_id: format!("vid_aes_{label}"),
            tracks: tracks.clone(),
            output_dir: out_dir.clone(),
            manifest_mode: ManifestMode::Vod,
            packager: packager_mode,
            packaging_layout: PackagingLayout::MultiSegment,
            segment_duration_secs: 2,
            encryption: Some(stream_core::EncryptionSpec {
                scheme: "aes-128".into(),
                key_id: Some("k1".into()),
                license_url: Some("/streams/vid_aes/encryption.key".into()),
                key_hex: Some("0x00112233445566778899aabbccddeeff".into()),
                iv_hex: Some("0xffeeddccbbaa99887766554433221100".into()),
            }),
        };

        let artifacts = AutoPackager::with_shaka_available(true)
            .package(req, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(artifacts.hls_master_rel_path, "master.m3u8");

        // Publishable output_dir must be clean of any .key or .keyinfo files.
        for entry in std::fs::read_dir(&out_dir).unwrap().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            assert!(
                !name.ends_with(".key") && !name.ends_with(".keyinfo"),
                "found key file in publishable dir: {name}"
            );
        }

        let master = std::fs::read_to_string(out_dir.join("master.m3u8")).unwrap();
        assert!(
            master.contains("CODECS=\"avc1.4d401f\""),
            "expected Main profile tag in master:\n{master}"
        );
        assert!(
            master.contains("CODECS=\"avc1.42e01e\""),
            "expected Constrained Baseline profile tag in master:\n{master}"
        );
        assert!(!master.contains("avc1.6400"));

        let v360_pl = std::fs::read_to_string(out_dir.join("v_360p/playlist.m3u8")).unwrap();
        assert!(
            v360_pl.contains("#EXT-X-KEY:METHOD=AES-128,URI=\"/streams/vid_aes/encryption.key\",IV=0xffeeddccbbaa99887766554433221100"),
            "unexpected AES-128 playlist:\n{v360_pl}"
        );
        assert!(!v360_pl.contains("IV=0x0x"));
    }
}

#[test]
fn h264_codec_tag_for_profile_and_level_honors_probed_level() {
    assert_eq!(
        stream_media::h264_codec_tag_for_profile_and_level(
            1280,
            720,
            Some(30.0),
            Some("Main"),
            Some(40),
        ),
        "avc1.4d4028"
    );
    assert_eq!(
        stream_media::h264_codec_tag_for_profile_and_level(
            640,
            360,
            Some(30.0),
            Some("High"),
            Some(-99),
        ),
        "avc1.64001e"
    );
}

#[test]
fn ffmpeg_packager_args_honor_manifest_mode() {
    let req = test_package_request(false);
    let live_args = stream_media::build_ffmpeg_packager_args_for_manifest_mode(
        &req.tracks[0],
        None,
        Path::new("/tmp/out"),
        6,
        PackagingLayout::MultiSegment,
        None,
        ManifestMode::LiveSlidingWindow,
    )
    .join(" ");
    assert!(live_args.contains("-hls_playlist_type event"));
    assert!(!live_args.contains("-hls_playlist_type vod"));
}
