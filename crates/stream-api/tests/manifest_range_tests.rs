use stream_api::{
    filter_and_rewrite_m3u8, parse_http_range, rewrite_media_playlist_m3u8, rewrite_mpd_base_url,
    rewrite_storyboard_vtt, RangeError,
};
use stream_core::CoreError;

#[test]
fn filter_and_rewrite_m3u8_keeps_audio_filters_variants_and_rewrites_cdn_urls() {
    let raw = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Default\",URI=\"a_default/playlist.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=4800000,RESOLUTION=1920x1080\nv_1080p/playlist.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=640x360\nv_360p/playlist.m3u8\n";
    let out = filter_and_rewrite_m3u8(
        raw,
        Some(&["360p".into()]),
        Some("https://cdn.example.com"),
        "vid_1",
    )
    .unwrap();
    assert!(!out.contains("v_1080p"));
    assert!(out.contains("https://cdn.example.com/videos/vid_1/cmaf/v_360p/playlist.m3u8"));
    assert!(
        out.contains("URI=\"https://cdn.example.com/videos/vid_1/cmaf/a_default/playlist.m3u8\"")
    );
}

#[test]
fn filter_m3u8_returns_validation_error_when_zero_profiles_match() {
    let raw = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n";
    let err = filter_and_rewrite_m3u8(raw, Some(&["1080p".into()]), None, "vid_1").unwrap_err();
    match err {
        CoreError::Validation(msg) => {
            assert!(
                msg.contains("360p"),
                "expected available profiles in message: {msg}"
            );
        }
        other => panic!("expected Validation error, got {other:?}"),
    }
}

#[test]
fn filter_and_rewrite_m3u8_handles_trailing_slash_absolute_uris_and_empty_filter() {
    let raw = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Default\",URI=\"https://static.example.com/audio.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=4800000\nv_1080p/playlist.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nhttps://external.example.com/v_360p/playlist.m3u8\n";

    // Empty slice filter keeps all variants; trailing slash on base URL is trimmed.
    let out = filter_and_rewrite_m3u8(
        raw,
        Some(&[]),
        Some("https://cdn.example.com/media///"),
        "vid_2",
    )
    .unwrap();
    assert!(out.contains("https://cdn.example.com/media/videos/vid_2/cmaf/v_1080p/playlist.m3u8"));
    assert!(out.contains("https://external.example.com/v_360p/playlist.m3u8"));
    assert!(out.contains("URI=\"https://static.example.com/audio.m3u8\""));
    assert!(!out.contains("/cmaf/https://"));
}

#[test]
fn filter_and_rewrite_m3u8_filters_iframe_streams_and_multiple_profiles_with_trimming() {
    let raw = "#EXTM3U\r\n#EXT-X-VERSION:7\r\n#EXT-X-STREAM-INF:BANDWIDTH=4800000\r\nv_1080p/playlist.m3u8\r\n#EXT-X-STREAM-INF:BANDWIDTH=2400000\r\nv_720p/playlist.m3u8\r\n#EXT-X-STREAM-INF:BANDWIDTH=800000\r\nv_360p/playlist.m3u8\r\n#EXT-X-I-FRAME-STREAM-INF:BANDWIDTH=400000,URI=\"v_1080p/iframe.m3u8\"\r\n#EXT-X-I-FRAME-STREAM-INF:BANDWIDTH=200000,URI=\"v_720p/iframe.m3u8\"\r\n";
    let out = filter_and_rewrite_m3u8(raw, Some(&[" 720p ".into(), "360p".into()]), None, "vid_3")
        .unwrap();
    assert!(!out.contains("v_1080p"));
    assert!(out.contains("v_720p/playlist.m3u8"));
    assert!(out.contains("v_360p/playlist.m3u8"));
    assert!(out.contains("URI=\"v_720p/iframe.m3u8\""));
}

#[test]
fn rewrite_media_playlist_m3u8_rewrites_map_and_segments() {
    let raw = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:6\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:6.0,\nseg_00001.m4s\n#EXTINF:4.0,\nhttps://already.cdn/seg_00002.m4s\n#EXT-X-ENDLIST\n";
    let unchanged = rewrite_media_playlist_m3u8(raw, None, "vid_1", "v_720p");
    assert_eq!(unchanged, raw);

    let rewritten =
        rewrite_media_playlist_m3u8(raw, Some("https://cdn.example.com/"), "vid_1", "v_720p/");
    assert!(rewritten
        .contains("#EXT-X-MAP:URI=\"https://cdn.example.com/videos/vid_1/cmaf/v_720p/init.mp4\""));
    assert!(rewritten.contains("https://cdn.example.com/videos/vid_1/cmaf/v_720p/seg_00001.m4s"));
    assert!(rewritten.contains("https://already.cdn/seg_00002.m4s"));
    assert!(!rewritten.contains("v_720p/https://"));
}

#[test]
fn rewrite_mpd_base_url_injects_or_replaces_cleanly() {
    let raw = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\" type=\"static\">\n  <Period id=\"0\">\n  </Period>\n</MPD>\n";
    assert_eq!(rewrite_mpd_base_url(raw, None, "vid_1"), raw);

    let out = rewrite_mpd_base_url(raw, Some("https://cdn.example.com/"), "vid_1");
    assert!(out.contains("<BaseURL>https://cdn.example.com/videos/vid_1/cmaf/</BaseURL>"));
    let mpd_pos = out.find("<MPD ").unwrap();
    let base_pos = out.find("<BaseURL>").unwrap();
    let period_pos = out.find("<Period").unwrap();
    assert!(mpd_pos < base_pos && base_pos < period_pos);

    // Calling again replaces existing top-level BaseURL instead of duplicating.
    let twice = rewrite_mpd_base_url(&out, Some("https://cdn2.example.com"), "vid_1");
    assert_eq!(twice.matches("<BaseURL>").count(), 1);
    assert!(twice.contains("<BaseURL>https://cdn2.example.com/videos/vid_1/cmaf/</BaseURL>"));

    // Self-closing <MPD/> expands cleanly with BaseURL.
    let self_closing = rewrite_mpd_base_url(
        "<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"/>",
        Some("https://cdn.example.com"),
        "vid_9",
    );
    assert_eq!(
        self_closing,
        "<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><BaseURL>https://cdn.example.com/videos/vid_9/cmaf/</BaseURL></MPD>"
    );
}

#[test]
fn parse_http_range_handles_single_byte_resource_and_edge_bounds() {
    assert_eq!(parse_http_range("bytes=0-0", 1), Ok((0, 0)));
    assert_eq!(parse_http_range("bytes=0-99", 1), Ok((0, 0)));
    assert_eq!(parse_http_range("bytes=0-", 1), Ok((0, 0)));
    assert_eq!(parse_http_range("bytes=-1", 1), Ok((0, 0)));
    assert_eq!(parse_http_range("bytes=-5", 1), Ok((0, 0)));
    assert_eq!(
        parse_http_range("bytes=1-1", 1),
        Err(RangeError::Unsatisfiable)
    );
}

#[test]
fn parse_http_range_supports_explicit_open_ended_and_suffix_ranges() {
    assert_eq!(parse_http_range("bytes=0-0", 100), Ok((0, 0)));
    assert_eq!(parse_http_range("bytes=10-19", 100), Ok((10, 19)));
    assert_eq!(parse_http_range("bytes=50-999", 100), Ok((50, 99)));
    assert_eq!(parse_http_range("bytes=50-", 100), Ok((50, 99)));
    assert_eq!(parse_http_range("bytes=-10", 100), Ok((90, 99)));
    assert_eq!(parse_http_range("bytes=-500", 100), Ok((0, 99)));
    assert_eq!(parse_http_range("Bytes=0-9", 100), Ok((0, 9)));
}

#[test]
fn parse_http_range_rejects_unsatisfiable_and_malformed_headers() {
    assert_eq!(
        parse_http_range("bytes=0-0", 0),
        Err(RangeError::Unsatisfiable)
    );
    assert_eq!(
        parse_http_range("bytes=-5", 0),
        Err(RangeError::Unsatisfiable)
    );
    assert_eq!(
        parse_http_range("bytes=-0", 100),
        Err(RangeError::Unsatisfiable)
    );
    assert_eq!(
        parse_http_range("bytes=100-105", 100),
        Err(RangeError::Unsatisfiable)
    );
    assert_eq!(
        parse_http_range("bytes=100-", 100),
        Err(RangeError::Unsatisfiable)
    );
    assert_eq!(
        parse_http_range("bytes=20-10", 100),
        Err(RangeError::Unsatisfiable)
    );
    assert_eq!(
        parse_http_range("bytes=0-1,2-3", 100),
        Err(RangeError::Unsatisfiable)
    );

    assert_eq!(
        parse_http_range("items=0-10", 100),
        Err(RangeError::Malformed)
    );
    assert_eq!(parse_http_range("bytes=", 100), Err(RangeError::Malformed));
    assert_eq!(parse_http_range("bytes=-", 100), Err(RangeError::Malformed));
    assert_eq!(
        parse_http_range("bytes=abc-def", 100),
        Err(RangeError::Malformed)
    );
    assert_eq!(
        parse_http_range("bytes=0-1-2", 100),
        Err(RangeError::Malformed)
    );
    assert_eq!(
        parse_http_range("bytes=+0-5", 100),
        Err(RangeError::Malformed)
    );
    assert_eq!(parse_http_range("bytes= 0-5", 100), Ok((0, 5)));
    assert_eq!(
        parse_http_range("bytes=0 -5", 100),
        Err(RangeError::Malformed)
    );
}

#[test]
fn rewrite_storyboard_vtt_rewrites_relative_sprites_and_preserves_metadata() {
    let raw = "WEBVTT\n\nNOTE\nMulti-line comment should remain untouched\n\n# inline hash comment\n00:00:00.000 --> 00:00:02.000\nsprite.jpg#xywh=0,0,160,90\n\n00:00:02.000 --> 00:00:04.000\n./thumbnails/sprite.jpg#xywh=160,0,160,90\n\n00:00:04.000 --> 00:00:06.000\nhttps://external.cdn.example/sprite.jpg#xywh=320,0,160,90\n";

    assert_eq!(rewrite_storyboard_vtt(raw, None, "vid_1"), raw);
    assert_eq!(rewrite_storyboard_vtt(raw, Some("   "), "vid_1"), raw);

    let rewritten = rewrite_storyboard_vtt(raw, Some("https://cdn.example.com/media/"), "vid_1");
    assert!(rewritten.starts_with("WEBVTT\n\nNOTE\nMulti-line comment should remain untouched\n\n"));
    assert!(rewritten.contains("# inline hash comment\n00:00:00.000 --> 00:00:02.000\n"));
    assert!(rewritten.contains(
        "https://cdn.example.com/media/videos/vid_1/thumbnails/sprite.jpg#xywh=0,0,160,90\n"
    ));
    assert!(rewritten.contains(
        "https://cdn.example.com/media/videos/vid_1/thumbnails/sprite.jpg#xywh=160,0,160,90\n"
    ));
    assert!(rewritten.contains("https://external.cdn.example/sprite.jpg#xywh=320,0,160,90\n"));
    assert!(!rewritten.contains("/thumbnails/https://"));
}

#[test]
fn dash_mpd_receives_token_and_edge_signing_with_xml_parser() {
    let raw = r#"<?xml version="1.0" encoding="UTF-8"?>
<!-- generated by shaka-packager -->
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" profiles="urn:mpeg:dash:profile:isoff-on-demand:2011" type="static">
  <Period id="0">
    <AdaptationSet mimeType="video/mp4">
      <Representation id="360p" bandwidth="800000">
        <SegmentTemplate initialization="v_360p/init.mp4" media="v_360p/seg_$Number$.m4s"/>
      </Representation>
    </AdaptationSet>
  </Period>
</MPD>"#;

    let edge_mpd = stream_api::manifest::rewrite_mpd_base_url_with_query(
        raw,
        Some("https://cdn.example.com"),
        "vid_xml",
        Some("Policy=abc&Signature=xyz&Key-Pair-Id=K1"),
    );
    assert!(edge_mpd.contains("<!-- generated by shaka-packager -->"));
    assert!(edge_mpd.contains("<BaseURL>https://cdn.example.com/videos/vid_xml/cmaf/</BaseURL>"));
    assert!(
        edge_mpd.contains(
            "initialization=\"v_360p/init.mp4?Policy=abc&amp;Signature=xyz&amp;Key-Pair-Id=K1\""
        ) || edge_mpd
            .contains("initialization=\"v_360p/init.mp4?Policy=abc&Signature=xyz&Key-Pair-Id=K1\""),
        "expected signed initialization template: {edge_mpd}"
    );
    assert!(
        edge_mpd.contains(
            "media=\"v_360p/seg_$Number$.m4s?Policy=abc&amp;Signature=xyz&amp;Key-Pair-Id=K1\""
        ) || edge_mpd
            .contains("media=\"v_360p/seg_$Number$.m4s?Policy=abc&Signature=xyz&Key-Pair-Id=K1\""),
        "expected signed media template: {edge_mpd}"
    );

    let tokenized = stream_api::propagate_playback_token_to_mpd(raw, "exp.sig=1");
    assert!(tokenized.contains("initialization=\"v_360p/init.mp4?token=exp.sig%3D1\""));
    assert!(tokenized.contains("media=\"v_360p/seg_$Number$.m4s?token=exp.sig%3D1\""));
}
