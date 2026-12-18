//! HLS and MPEG-DASH manifest filtering and CDN base-URL rewriting.

use quick_xml::events::{BytesEnd, BytesStart, BytesText, Event};
use quick_xml::{Reader, Writer};
use stream_core::{CoreError, CoreResult};

/// Filters an HLS multivariant master playlist by profile name and optionally rewrites relative
/// URIs to point at `public_base_url`.
pub fn filter_and_rewrite_m3u8(
    raw: &str,
    profiles_filter: Option<&[String]>,
    public_base_url: Option<&str>,
    video_id: &str,
) -> CoreResult<String> {
    let base = normalize_base_url(public_base_url);
    let active_filter: Option<Vec<&str>> = profiles_filter
        .filter(|list| !list.is_empty())
        .map(|list| list.iter().map(|s| s.trim()).collect());

    let mut out = String::with_capacity(raw.len());
    let mut available_profiles: Vec<String> = Vec::new();
    let mut kept_variants: usize = 0;

    let mut lines = raw.lines();
    while let Some(line) = lines.next() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        if trimmed.starts_with("#EXT-X-STREAM-INF:") {
            // Pair #EXT-X-STREAM-INF with its following variant URI line, preserving
            // any intermediate extension/comment lines cleanly.
            let mut pending_tags: Vec<&str> = Vec::new();
            let mut variant_uri: Option<&str> = None;
            for next_line in lines.by_ref() {
                let next_trimmed = next_line.trim();
                if next_trimmed.is_empty() {
                    continue;
                }
                if !next_trimmed.starts_with('#') {
                    variant_uri = Some(next_trimmed);
                    break;
                }
                pending_tags.push(next_trimmed);
            }

            let Some(uri) = variant_uri else {
                continue;
            };

            let profile = extract_variant_profile(uri);
            if let Some(p) = profile {
                if !available_profiles.iter().any(|existing| existing == p) {
                    available_profiles.push(p.to_string());
                }
            }

            let keep = match &active_filter {
                Some(allowed) => profile.is_some_and(|p| allowed.contains(&p)),
                None => true,
            };

            if keep {
                kept_variants += 1;
                out.push_str(trimmed);
                out.push('\n');
                for tag in pending_tags {
                    out.push_str(tag);
                    out.push('\n');
                }
                out.push_str(&rewrite_relative_uri(uri, base, video_id, None));
                out.push('\n');
            }
        } else if trimmed.starts_with("#EXT-X-I-FRAME-STREAM-INF:") {
            let keep = match &active_filter {
                Some(allowed) => find_uri_attr_span(trimmed)
                    .and_then(|(start, end)| extract_variant_profile(&trimmed[start..end]))
                    .is_some_and(|p| allowed.contains(&p)),
                None => true,
            };

            if keep {
                out.push_str(&rewrite_uri_attr(trimmed, base, video_id, None));
                out.push('\n');
            }
        } else if trimmed.starts_with("#EXT-X-MEDIA:") {
            out.push_str(&rewrite_uri_attr(trimmed, base, video_id, None));
            out.push('\n');
        } else {
            out.push_str(trimmed);
            out.push('\n');
        }
    }

    if let Some(allowed) = active_filter {
        if kept_variants == 0 {
            return Err(CoreError::Validation(format!(
                "no matching HLS profiles for [{}]; available profiles: [{}]",
                allowed.join(", "),
                available_profiles.join(", ")
            )));
        }
    }

    Ok(out)
}

/// Rewrites segment and init map URIs inside an HLS media playlist to `public_base_url`.
pub fn rewrite_media_playlist_m3u8(
    raw: &str,
    public_base_url: Option<&str>,
    video_id: &str,
    playlist_rel_dir: &str,
) -> String {
    let Some(base) = normalize_base_url(public_base_url) else {
        return raw.to_string();
    };
    rewrite_media_playlist_m3u8_with_map(raw, |uri| {
        rewrite_relative_uri(uri, Some(base), video_id, Some(playlist_rel_dir))
    })
}

/// Transforms relative media/init URIs inside an HLS media playlist using `transform_uri`,
/// strictly preserving `#EXT-X-KEY`, `#EXT-X-SESSION-KEY`, and root-relative (`/streams/...`) URIs.
pub fn rewrite_media_playlist_m3u8_with_map<F>(raw: &str, mut transform_uri: F) -> String
where
    F: FnMut(&str) -> String,
{
    let mut out = String::with_capacity(raw.len());
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('#') {
            if trimmed.starts_with("#EXT-X-KEY:") || trimmed.starts_with("#EXT-X-SESSION-KEY:") {
                out.push_str(trimmed);
            } else if let Some((start, end)) = find_uri_attr_span(trimmed) {
                let inner = &trimmed[start..end];
                if inner.trim_start().starts_with('/') {
                    out.push_str(trimmed);
                } else {
                    let replaced = transform_uri(inner);
                    out.push_str(&trimmed[..start]);
                    out.push_str(&replaced);
                    out.push_str(&trimmed[end..]);
                }
            } else {
                out.push_str(trimmed);
            }
        } else if trimmed.starts_with('/') {
            out.push_str(trimmed);
        } else {
            out.push_str(&transform_uri(trimmed));
        }
        out.push('\n');
    }

    out
}

/// Collects unique relative/non-root URIs referenced in an HLS media playlist (media segments and
/// `#EXT-X-MAP`/`#EXT-X-MEDIA` `URI="..."`, excluding `#EXT-X-KEY`, `#EXT-X-SESSION-KEY`, `http(s)://`, and `/...`).
pub fn collect_media_playlist_uris(raw: &str) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    let mut uris = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let candidate = if trimmed.starts_with('#') {
            if trimmed.starts_with("#EXT-X-KEY:") || trimmed.starts_with("#EXT-X-SESSION-KEY:") {
                None
            } else {
                find_uri_attr_span(trimmed).map(|(s, e)| &trimmed[s..e])
            }
        } else {
            Some(trimmed)
        };
        if let Some(uri) = candidate {
            if !uri.trim_start().starts_with('/')
                && !is_absolute_http_uri(uri)
                && seen.insert(uri.to_string())
            {
                uris.push(uri.to_string());
            }
        }
    }
    uris
}

/// Injects or replaces `<BaseURL>` inside a DASH MPD manifest using an XML parser (`quick-xml`)
/// when `public_base_url` is set, preserving namespaces, comments, and formatting cleanly.
pub fn rewrite_mpd_base_url(raw: &str, public_base_url: Option<&str>, video_id: &str) -> String {
    let Some(base) = normalize_base_url(public_base_url) else {
        return raw.to_string();
    };
    let target_url = format!("{base}/videos/{video_id}/cmaf/");
    rewrite_mpd_base_url_exact(raw, &target_url).unwrap_or_else(|| raw.to_string())
}

/// Rewrites MPD `<BaseURL>` to `{base}/videos/{video_id}/cmaf/` (kept query-free per RFC 3986
/// Section 5.2.2) and appends optional edge-signing `prefix_query` parameters onto DASH
/// `initialization`, `media`, `sourceURL`, and Representation-level `<BaseURL>` targets.
pub fn rewrite_mpd_base_url_with_query(
    raw: &str,
    public_base_url: Option<&str>,
    video_id: &str,
    prefix_query: Option<&str>,
) -> String {
    let mpd = if public_base_url.is_some() {
        rewrite_mpd_base_url(raw, public_base_url, video_id)
    } else {
        raw.to_string()
    };
    if let Some(q) = prefix_query
        .map(str::trim)
        .map(|s| s.trim_start_matches(['?', '&']))
        .filter(|q| !q.is_empty())
    {
        return apply_query_params_to_mpd_segments(&mpd, q);
    }
    mpd
}

/// Appends raw pre-encoded CDN query parameters onto DASH `initialization`, `media`, `sourceURL`,
/// and Representation/AdaptationSet-level `<BaseURL>` targets while keeping MPD-level directory
/// `<BaseURL>` elements query-free per RFC 3986 relative resolution.
pub fn apply_query_params_to_mpd_segments(raw: &str, raw_query: &str) -> String {
    let q = raw_query.trim().trim_start_matches(['?', '&']);
    if q.is_empty() {
        return raw.to_string();
    }
    rewrite_mpd_query_elements(raw, q, true, false)
}

fn base_url_tag_name(mpd_prefix: Option<&str>) -> String {
    match mpd_prefix {
        Some(prefix) if !prefix.is_empty() => format!("{prefix}:BaseURL"),
        _ => "BaseURL".to_string(),
    }
}

fn rewrite_mpd_base_url_exact(raw: &str, target_url: &str) -> Option<String> {
    let mut reader = Reader::from_str(raw);
    let mut writer = Writer::new(Vec::with_capacity(raw.len() + target_url.len() + 32));
    let mut depth: usize = 0;
    let mut saw_mpd = false;
    let mut mpd_prefix: Option<String> = None;
    let mut injected_or_replaced = false;
    let mut skip_base_url_inner = false;

    loop {
        match reader.read_event() {
            Ok(Event::Eof) => break,
            Ok(Event::Start(e)) => {
                let local_name = e.local_name();
                let is_mpd = local_name.as_ref() == "MPD";
                let is_base_url = depth == 1 && local_name.as_ref() == "BaseURL";
                if skip_base_url_inner {
                    depth += 1;
                    continue;
                }
                if is_mpd && depth == 0 {
                    mpd_prefix = e.name().prefix().map(|p| p.into_inner().to_string());
                }
                if depth == 1 && !injected_or_replaced && !is_base_url {
                    let tag = base_url_tag_name(mpd_prefix.as_deref());
                    write_base_url_element(&mut writer, &tag, target_url).ok()?;
                    injected_or_replaced = true;
                }
                if is_base_url {
                    if !injected_or_replaced {
                        let tag = e.name().as_ref().to_string();
                        write_base_url_element(&mut writer, &tag, target_url).ok()?;
                        injected_or_replaced = true;
                    }
                    skip_base_url_inner = true;
                    depth += 1;
                    continue;
                }
                if is_mpd {
                    saw_mpd = true;
                }
                writer.write_event(Event::Start(e.into_owned())).ok()?;
                depth += 1;
            }
            Ok(Event::Empty(e)) => {
                let qname_owned = e.name().as_ref().to_string();
                let local_owned = e.local_name().as_ref().to_string();
                if local_owned == "MPD" && depth == 0 {
                    saw_mpd = true;
                    mpd_prefix = e.name().prefix().map(|p| p.into_inner().to_string());
                    let owned = e.into_owned();
                    writer.write_event(Event::Start(owned)).ok()?;
                    let tag = base_url_tag_name(mpd_prefix.as_deref());
                    write_base_url_element(&mut writer, &tag, target_url).ok()?;
                    writer
                        .write_event(Event::End(BytesEnd::new(qname_owned)))
                        .ok()?;
                    injected_or_replaced = true;
                } else {
                    if depth == 1 && !injected_or_replaced && local_owned != "BaseURL" {
                        let tag = base_url_tag_name(mpd_prefix.as_deref());
                        write_base_url_element(&mut writer, &tag, target_url).ok()?;
                        injected_or_replaced = true;
                    }
                    if !(depth == 1 && local_owned == "BaseURL") {
                        writer.write_event(Event::Empty(e.into_owned())).ok()?;
                    } else if !injected_or_replaced {
                        write_base_url_element(&mut writer, &qname_owned, target_url).ok()?;
                        injected_or_replaced = true;
                    }
                }
            }
            Ok(Event::End(e)) => {
                depth = depth.saturating_sub(1);
                let end_is_base = e.local_name().as_ref() == "BaseURL";
                let end_is_mpd = e.local_name().as_ref() == "MPD";
                if skip_base_url_inner && depth == 1 && end_is_base {
                    skip_base_url_inner = false;
                    continue;
                }
                if skip_base_url_inner {
                    continue;
                }
                if depth == 0 && end_is_mpd && !injected_or_replaced {
                    let tag = base_url_tag_name(mpd_prefix.as_deref());
                    write_base_url_element(&mut writer, &tag, target_url).ok()?;
                    injected_or_replaced = true;
                }
                writer.write_event(Event::End(e.into_owned())).ok()?;
            }
            Ok(ev) => {
                if skip_base_url_inner {
                    continue;
                }
                // Delay whitespace/text right after <MPD> only until child/BaseURL is emitted?
                // Wait: preserving original leading newline before injected <BaseURL> matches existing style!
                writer.write_event(ev.into_owned()).ok()?;
            }
            Err(_) => return None,
        }
    }

    if !saw_mpd {
        return None;
    }
    String::from_utf8(writer.into_inner()).ok()
}

fn write_base_url_element(
    writer: &mut Writer<Vec<u8>>,
    tag_name: &str,
    target_url: &str,
) -> std::io::Result<()> {
    writer.write_event(Event::Start(BytesStart::new(tag_name)))?;
    writer.write_event(Event::Text(BytesText::new(target_url)))?;
    writer.write_event(Event::End(BytesEnd::new(tag_name)))?;
    Ok(())
}

/// Rewrites relative storyboard sprite image references in a WebVTT cues file when
/// `public_base_url` is configured, preserving headers, comments, `NOTE` blocks,
/// timestamps, empty lines, and absolute `http(s)://` URLs.
pub fn rewrite_storyboard_vtt(raw: &str, public_base_url: Option<&str>, video_id: &str) -> String {
    let Some(base) = normalize_base_url(public_base_url) else {
        return raw.to_string();
    };
    rewrite_storyboard_vtt_with_map(raw, |trimmed| {
        let clean = trimmed.trim_start_matches("./");
        let clean = clean.strip_prefix("thumbnails/").unwrap_or(clean);
        format!("{base}/videos/{video_id}/thumbnails/{clean}")
    })
}

/// Transforms relative cue image URIs inside a WebVTT storyboard file while preserving headers,
/// `NOTE` blocks, timestamps, comments, root-relative paths, and `http(s)://` URLs.
pub fn rewrite_storyboard_vtt_with_map<F>(raw: &str, transform_uri: F) -> String
where
    F: FnMut(&str) -> String,
{
    rewrite_storyboard_vtt_inner(raw, false, transform_uri)
}

fn rewrite_storyboard_vtt_inner<F>(
    raw: &str,
    include_root_relative: bool,
    mut transform_uri: F,
) -> String
where
    F: FnMut(&str) -> String,
{
    let mut out = String::with_capacity(raw.len());
    let mut in_note_block = false;

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            in_note_block = false;
            out.push('\n');
            continue;
        }

        if in_note_block {
            out.push_str(line);
            out.push('\n');
            continue;
        }

        let without_bom = trimmed.trim_start_matches('\u{feff}');
        if without_bom == "WEBVTT"
            || without_bom.starts_with("WEBVTT ")
            || without_bom.starts_with("WEBVTT\t")
        {
            out.push_str(line);
            out.push('\n');
            continue;
        }

        if trimmed == "NOTE" || trimmed.starts_with("NOTE ") || trimmed.starts_with("NOTE\t") {
            in_note_block = true;
            out.push_str(line);
            out.push('\n');
            continue;
        }

        if trimmed.starts_with('#')
            || (!include_root_relative && trimmed.starts_with('/'))
            || trimmed.contains("-->")
            || is_absolute_http_uri(trimmed)
        {
            out.push_str(line);
            out.push('\n');
            continue;
        }

        out.push_str(&transform_uri(trimmed));
        out.push('\n');
    }

    out
}

/// Appends `?token=<tok>` (or `&token=<tok>`) onto API-proxied relative template attributes
/// (`media`, `initialization`, `sourceURL`) and relative `<BaseURL>` elements inside an MPD document.
pub fn propagate_playback_token_to_mpd(raw: &str, token: &str) -> String {
    let trimmed_token = token.trim();
    if trimmed_token.is_empty() {
        return raw.to_string();
    }
    let encoded_token = encode_query_component(trimmed_token);
    rewrite_mpd_query_elements(raw, &format!("token={encoded_token}"), false, true)
}

fn rewrite_mpd_query_elements(
    raw: &str,
    raw_query_pair: &str,
    skip_root_dir_base_url: bool,
    relative_only: bool,
) -> String {
    let mut reader = Reader::from_str(raw);
    let mut writer = Writer::new(Vec::with_capacity(raw.len() + 128));
    let mut in_base_url = false;
    let mut base_url_buf = String::new();
    let mut element_stack: Vec<String> = Vec::new();

    loop {
        match reader.read_event() {
            Ok(Event::Eof) => break,
            Ok(Event::Start(e)) => {
                let local = e.local_name().as_ref().to_string();
                if local == "BaseURL" {
                    in_base_url = true;
                    base_url_buf.clear();
                    element_stack.push(local);
                    writer.write_event(Event::Start(e.into_owned())).ok();
                } else {
                    element_stack.push(local);
                    let rewritten = rewrite_mpd_tag_attrs(e, raw_query_pair, relative_only);
                    writer.write_event(Event::Start(rewritten)).ok();
                }
            }
            Ok(Event::Empty(e)) => {
                let rewritten = rewrite_mpd_tag_attrs(e, raw_query_pair, relative_only);
                writer.write_event(Event::Empty(rewritten)).ok();
            }
            Ok(Event::Text(t)) if in_base_url => {
                base_url_buf.push_str(t.xml10_content().as_ref());
            }
            Ok(Event::GeneralRef(r)) if in_base_url => {
                if let Ok(Some(ch)) = r.resolve_char_ref() {
                    base_url_buf.push(ch);
                } else if let Some(resolved) = quick_xml::escape::resolve_xml_entity(r.as_ref()) {
                    base_url_buf.push_str(resolved);
                } else {
                    base_url_buf.push('&');
                    base_url_buf.push_str(r.as_ref());
                    base_url_buf.push(';');
                }
            }
            Ok(Event::End(e)) => {
                if e.local_name().as_ref() == "BaseURL" && in_base_url {
                    let trimmed = base_url_buf.trim();
                    let under_rep = element_stack
                        .iter()
                        .any(|tag| tag == "Representation" || tag == "AdaptationSet");
                    let is_dir_base = trimmed.ends_with('/') || !under_rep;
                    let should_rewrite = !trimmed.is_empty()
                        && (!relative_only || is_api_proxied_relative_uri(trimmed))
                        && (!skip_root_dir_base_url || !is_dir_base);
                    let out_txt = if should_rewrite {
                        append_raw_query(trimmed, raw_query_pair)
                    } else {
                        base_url_buf.clone()
                    };
                    writer
                        .write_event(Event::Text(BytesText::new(&out_txt)))
                        .ok();
                    in_base_url = false;
                    base_url_buf.clear();
                }
                element_stack.pop();
                writer.write_event(Event::End(e.into_owned())).ok();
            }
            Ok(ev) => {
                writer.write_event(ev.into_owned()).ok();
            }
            Err(_) => return raw.to_string(),
        }
    }

    String::from_utf8(writer.into_inner()).unwrap_or_else(|_| raw.to_string())
}

fn rewrite_mpd_tag_attrs(
    e: BytesStart<'_>,
    raw_query_pair: &str,
    relative_only: bool,
) -> BytesStart<'static> {
    let owned = e.into_owned();
    let tag_name = owned.name().as_ref().to_string();
    let mut out = BytesStart::new(tag_name);
    for attr_res in owned.attributes() {
        let Ok(attr) = attr_res else {
            continue;
        };
        let key_str = attr.key.as_ref();
        #[allow(deprecated)]
        let Ok(unescaped) = attr.unescape_value() else {
            out.push_attribute(attr);
            continue;
        };
        let should_rewrite = matches!(
            attr.key.local_name().as_ref(),
            "media" | "initialization" | "sourceURL"
        ) && (!relative_only
            || is_api_proxied_relative_uri(unescaped.as_ref()));
        if should_rewrite {
            let updated = append_raw_query(unescaped.as_ref(), raw_query_pair);
            out.push_attribute((key_str, updated.as_str()));
        } else {
            out.push_attribute(attr);
        }
    }
    out
}

/// Appends `?token=<tok>` (or `&token=<tok>` when query parameters already exist) onto relative
/// API-proxied URIs in an HLS master or media playlist (child playlists, `#EXT-X-MAP`,
/// `#EXT-X-KEY`, `#EXT-X-SESSION-KEY`, `#EXT-X-MEDIA`, `#EXT-X-I-FRAME-STREAM-INF`, and
/// media segments), while leaving external `http(s)://` CDN/presigned URLs untouched.
pub fn propagate_playback_token_to_hls(raw: &str, token: &str) -> String {
    let trimmed_token = token.trim();
    if trimmed_token.is_empty() {
        return raw.to_string();
    }
    let encoded_token = encode_query_component(trimmed_token);

    let mut out = String::with_capacity(raw.len());
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            out.push('\n');
            continue;
        }
        if trimmed.starts_with('#') {
            if let Some((start, end)) = find_uri_attr_span(trimmed) {
                let inner = &trimmed[start..end];
                if is_api_proxied_relative_uri(inner) {
                    let updated = append_query_token(inner, &encoded_token);
                    out.push_str(&trimmed[..start]);
                    out.push_str(&updated);
                    out.push_str(&trimmed[end..]);
                } else {
                    out.push_str(trimmed);
                }
            } else {
                out.push_str(trimmed);
            }
        } else if is_api_proxied_relative_uri(trimmed) {
            out.push_str(&append_query_token(trimmed, &encoded_token));
        } else {
            out.push_str(trimmed);
        }
        out.push('\n');
    }
    out
}

/// Appends `?token=<tok>` before any `#xywh=...` fragment onto relative storyboard sprite
/// references in a WebVTT cues file, leaving external `http(s)://` URLs untouched.
pub fn propagate_playback_token_to_vtt(raw: &str, token: &str) -> String {
    let trimmed_token = token.trim();
    if trimmed_token.is_empty() {
        return raw.to_string();
    }
    let encoded_token = encode_query_component(trimmed_token);
    rewrite_storyboard_vtt_inner(raw, true, |uri| {
        if is_api_proxied_relative_uri(uri) {
            append_query_token(uri, &encoded_token)
        } else {
            uri.to_string()
        }
    })
}

/// Collects unique relative cue image paths (without `#xywh=...` fragments) in a storyboard WebVTT file.
pub fn collect_storyboard_vtt_targets(raw: &str) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    let mut targets = Vec::new();
    let _ = rewrite_storyboard_vtt_with_map(raw, |trimmed| {
        let (path_part, _) = trimmed.split_once('#').unwrap_or((trimmed, ""));
        if seen.insert(path_part.to_string()) {
            targets.push(path_part.to_string());
        }
        String::new()
    });
    targets
}

fn normalize_base_url(public_base_url: Option<&str>) -> Option<&str> {
    public_base_url
        .map(|b| b.trim().trim_end_matches('/'))
        .filter(|b| !b.is_empty())
}

fn is_absolute_http_uri(uri: &str) -> bool {
    uri.get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
        || uri
            .get(..8)
            .is_some_and(|p| p.eq_ignore_ascii_case("https://"))
}

fn is_api_proxied_relative_uri(uri: &str) -> bool {
    let trimmed = uri.trim();
    if trimmed.is_empty() {
        return false;
    }
    !(is_absolute_http_uri(trimmed)
        || trimmed.starts_with("//")
        || trimmed
            .get(..5)
            .is_some_and(|p| p.eq_ignore_ascii_case("data:"))
        || trimmed
            .get(..4)
            .is_some_and(|p| p.eq_ignore_ascii_case("skd:")))
}

fn encode_query_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'~' | b'-') {
            encoded.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn append_query_token(uri: &str, encoded_token: &str) -> String {
    append_raw_query(uri, &format!("token={encoded_token}"))
}

fn append_raw_query(uri: &str, raw_query_pair: &str) -> String {
    let (base_and_query, frag) = match uri.split_once('#') {
        Some((head, f)) => (head, Some(f)),
        None => (uri, None),
    };
    let clean_pair = raw_query_pair.trim().trim_start_matches(['?', '&']);
    if clean_pair.is_empty() {
        return uri.to_string();
    }
    let updated = if let Some((_path, query)) = base_and_query.split_once('?') {
        if clean_pair.starts_with("token=")
            && query
                .split('&')
                .any(|pair| pair == "token" || pair.starts_with("token="))
        {
            base_and_query.to_string()
        } else if query.is_empty() {
            format!("{base_and_query}{clean_pair}")
        } else {
            format!("{base_and_query}&{clean_pair}")
        }
    } else {
        format!("{base_and_query}?{clean_pair}")
    };
    match frag {
        Some(f) => format!("{updated}#{f}"),
        None => updated,
    }
}

fn rewrite_relative_uri(
    uri: &str,
    base: Option<&str>,
    video_id: &str,
    sub_dir: Option<&str>,
) -> String {
    let Some(base) = base else {
        return uri.to_string();
    };
    if is_absolute_http_uri(uri) || uri.trim_start().starts_with('/') {
        return uri.to_string();
    }

    let clean_uri = uri.trim_start_matches("./");
    match sub_dir
        .map(|d| d.trim().trim_matches('/'))
        .filter(|d| !d.is_empty())
    {
        Some(dir) => format!("{base}/videos/{video_id}/cmaf/{dir}/{clean_uri}"),
        None => format!("{base}/videos/{video_id}/cmaf/{clean_uri}"),
    }
}

fn extract_variant_profile(uri: &str) -> Option<&str> {
    let path = uri.split(['?', '#']).next().unwrap_or(uri);
    let mut parts = path.rsplit('/');
    let _filename = parts.next()?;
    for dir in parts {
        if let Some(profile) = dir.strip_prefix("v_") {
            if !profile.is_empty() {
                return Some(profile);
            }
        }
    }
    None
}

fn find_uri_attr_span(line: &str) -> Option<(usize, usize)> {
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut in_quotes = false;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            in_quotes = !in_quotes;
            i += 1;
            continue;
        }
        if !in_quotes && i + 5 <= bytes.len() && &bytes[i..i + 5] == b"URI=\"" {
            let valid_boundary = i == 0 || matches!(bytes[i - 1], b':' | b',' | b' ' | b'\t');
            if valid_boundary {
                let val_start = i + 5;
                if let Some(rel_end) = line[val_start..].find('"') {
                    return Some((val_start, val_start + rel_end));
                }
            }
        }
        i += 1;
    }
    None
}

fn rewrite_uri_attr(
    line: &str,
    base: Option<&str>,
    video_id: &str,
    sub_dir: Option<&str>,
) -> String {
    if base.is_none() {
        return line.to_string();
    }
    if let Some((start, end)) = find_uri_attr_span(line) {
        let rewritten = rewrite_relative_uri(&line[start..end], base, video_id, sub_dir);
        format!("{}{}{}", &line[..start], rewritten, &line[end..])
    } else {
        line.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrite_mpd_base_url_handles_namespace_prefixed_mpd_and_base_url() {
        let with_existing = r#"<mpd:MPD xmlns:mpd="urn:mpeg:dash:schema:mpd:2011"><mpd:BaseURL>old/</mpd:BaseURL><mpd:Period id="0"/></mpd:MPD>"#;
        let replaced =
            rewrite_mpd_base_url(with_existing, Some("https://cdn.example.com"), "vid_ns");
        assert_eq!(replaced.matches("BaseURL>").count(), 2); // opening + closing
        assert!(replaced
            .contains("<mpd:BaseURL>https://cdn.example.com/videos/vid_ns/cmaf/</mpd:BaseURL>"));
        assert!(!replaced.contains("old/"));
        assert!(replaced.contains("<mpd:Period id=\"0\"/>"));

        let without_base =
            r#"<mpd:MPD xmlns:mpd="urn:mpeg:dash:schema:mpd:2011"><mpd:Period id="0"/></mpd:MPD>"#;
        let injected =
            rewrite_mpd_base_url(without_base, Some("https://cdn.example.com"), "vid_ns");
        assert!(injected.contains(
            "<mpd:BaseURL>https://cdn.example.com/videos/vid_ns/cmaf/</mpd:BaseURL><mpd:Period"
        ));

        let self_closing = r#"<mpd:MPD xmlns:mpd="urn:mpeg:dash:schema:mpd:2011"/>"#;
        let expanded =
            rewrite_mpd_base_url(self_closing, Some("https://cdn.example.com"), "vid_ns");
        assert_eq!(
            expanded,
            r#"<mpd:MPD xmlns:mpd="urn:mpeg:dash:schema:mpd:2011"><mpd:BaseURL>https://cdn.example.com/videos/vid_ns/cmaf/</mpd:BaseURL></mpd:MPD>"#
        );
    }

    #[test]
    fn propagate_playback_token_to_mpd_handles_namespaced_base_url_and_unescapes_amp_attrs() {
        let raw = r#"<mpd:MPD xmlns:mpd="urn:mpeg:dash:schema:mpd:2011">
  <mpd:BaseURL>cmaf/?Policy=abc&amp;Signature=xyz</mpd:BaseURL>
  <mpd:Period id="0">
    <mpd:AdaptationSet mimeType="video/mp4">
      <mpd:Representation id="360p" bandwidth="800000">
        <mpd:SegmentTemplate initialization="v_360p/init.mp4?Policy=abc&amp;Signature=xyz" media="v_360p/seg_$Number$.m4s?Policy=abc&amp;Signature=xyz" sourceURL="https://cdn.example.com/ext.mp4?Policy=abc&amp;Signature=xyz"/>
      </mpd:Representation>
    </mpd:AdaptationSet>
  </mpd:Period>
</mpd:MPD>"#;

        let out = propagate_playback_token_to_mpd(raw, "tok=1");
        assert!(
            !out.contains("&amp;amp;"),
            "MPD output must not double-escape XML entities: {out}"
        );
        assert!(
            out.contains(
                "<mpd:BaseURL>cmaf/?Policy=abc&amp;Signature=xyz&amp;token=tok%3D1</mpd:BaseURL>"
            ),
            "unexpected BaseURL rewrite: {out}"
        );
        assert!(
            out.contains(
                "initialization=\"v_360p/init.mp4?Policy=abc&amp;Signature=xyz&amp;token=tok%3D1\""
            ),
            "unexpected initialization attr: {out}"
        );
        assert!(
            out.contains(
                "media=\"v_360p/seg_$Number$.m4s?Policy=abc&amp;Signature=xyz&amp;token=tok%3D1\""
            ),
            "unexpected media attr: {out}"
        );
        assert!(
            out.contains(
                "sourceURL=\"https://cdn.example.com/ext.mp4?Policy=abc&amp;Signature=xyz\""
            ),
            "external sourceURL must stay untouched: {out}"
        );
    }

    #[test]
    fn propagate_playback_token_to_vtt_rewrites_root_relative_and_relative_cues() {
        let vtt = "WEBVTT\n\n00:00:00.000 --> 00:00:04.000\nsprite.jpg#xywh=0,0,160,90\n\n00:00:04.000 --> 00:00:08.000\n/streams/v1/thumbnails/sprite.jpg#xywh=160,0,160,90\n\n00:00:08.000 --> 00:00:12.000\nhttps://cdn.example.com/videos/v1/thumbnails/sprite.jpg?Signature=abc#xywh=320,0,160,90\n";
        let out = propagate_playback_token_to_vtt(vtt, "t=1");
        assert!(out.contains("sprite.jpg?token=t%3D1#xywh=0,0,160,90\n"));
        assert!(out.contains("/streams/v1/thumbnails/sprite.jpg?token=t%3D1#xywh=160,0,160,90\n"));
        assert!(out.contains(
            "https://cdn.example.com/videos/v1/thumbnails/sprite.jpg?Signature=abc#xywh=320,0,160,90\n"
        ));
    }
}
