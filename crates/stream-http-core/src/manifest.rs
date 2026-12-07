//! HLS and MPEG-DASH manifest filtering and CDN base-URL rewriting.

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
            // Pair #EXT-X-STREAM-INF with its following variant URI line.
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

/// Injects or replaces `<BaseURL>` inside a DASH MPD manifest when `public_base_url` is set.
pub fn rewrite_mpd_base_url(raw: &str, public_base_url: Option<&str>, video_id: &str) -> String {
    let Some(base) = normalize_base_url(public_base_url) else {
        return raw.to_string();
    };

    let Some((_mpd_start, mpd_end, self_closing)) = find_mpd_open_tag(raw) else {
        return raw.to_string();
    };

    let target_url = format!("{base}/videos/{video_id}/cmaf/");
    let base_tag = format!("<BaseURL>{}</BaseURL>", escape_xml_text(&target_url));

    if self_closing {
        let before_slash = raw[..mpd_end - 2].trim_end();
        let after = &raw[mpd_end..];
        return format!("{before_slash}>{base_tag}</MPD>{after}");
    }

    let after_open = mpd_end;
    let header_end = raw[after_open..]
        .find("<Period")
        .or_else(|| raw[after_open..].find("</MPD>"))
        .map_or(raw.len(), |rel| after_open + rel);
    let header_slice = &raw[after_open..header_end];

    if let Some((rel_start, rel_end)) = find_element_span(header_slice, "BaseURL") {
        let abs_start = after_open + rel_start;
        let abs_end = after_open + rel_end;
        return format!("{}{}{}", &raw[..abs_start], base_tag, &raw[abs_end..]);
    }

    let indent = if raw[after_open..].starts_with('\n') || raw[after_open..].starts_with("\r\n") {
        "\n  "
    } else {
        ""
    };
    format!(
        "{}{}{}{}",
        &raw[..after_open],
        indent,
        base_tag,
        &raw[after_open..]
    )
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
pub fn rewrite_storyboard_vtt_with_map<F>(raw: &str, mut transform_uri: F) -> String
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
            || trimmed.starts_with('/')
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
    rewrite_storyboard_vtt_with_map(raw, |uri| {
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
    let (base_and_query, frag) = match uri.split_once('#') {
        Some((head, f)) => (head, Some(f)),
        None => (uri, None),
    };
    let updated = if let Some((_path, query)) = base_and_query.split_once('?') {
        if query
            .split('&')
            .any(|pair| pair == "token" || pair.starts_with("token="))
        {
            base_and_query.to_string()
        } else if query.is_empty() {
            format!("{base_and_query}token={encoded_token}")
        } else {
            format!("{base_and_query}&token={encoded_token}")
        }
    } else {
        format!("{base_and_query}?token={encoded_token}")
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

fn find_mpd_open_tag(xml: &str) -> Option<(usize, usize, bool)> {
    let bytes = xml.as_bytes();
    let mut pos = 0;
    while let Some(rel) = xml[pos..].find("<MPD") {
        let start = pos + rel;
        let after = start + 4;
        if after < bytes.len()
            && (bytes[after].is_ascii_whitespace() || matches!(bytes[after], b'>' | b'/'))
        {
            let mut i = after;
            let mut quote: Option<u8> = None;
            while i < bytes.len() {
                let b = bytes[i];
                if let Some(q) = quote {
                    if b == q {
                        quote = None;
                    }
                } else if b == b'"' || b == b'\'' {
                    quote = Some(b);
                } else if b == b'>' {
                    let self_closing = i > after && bytes[i - 1] == b'/';
                    return Some((start, i + 1, self_closing));
                }
                i += 1;
            }
            return None;
        }
        pos = after;
    }
    None
}

fn find_element_span(slice: &str, tag_name: &str) -> Option<(usize, usize)> {
    let open_prefix = format!("<{tag_name}");
    let close_tag = format!("</{tag_name}>");
    let start = slice.find(&open_prefix)?;
    let after_name = start + open_prefix.len();
    let next_byte = slice.as_bytes().get(after_name).copied()?;
    if !next_byte.is_ascii_whitespace() && next_byte != b'>' {
        return None;
    }
    let close_rel = slice[after_name..].find(&close_tag)?;
    let end = after_name + close_rel + close_tag.len();
    Some((start, end))
}

fn escape_xml_text(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}
