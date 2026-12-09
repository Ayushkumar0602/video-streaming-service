//! Safe storage key builders that prevent path traversal across storage backends.

use std::path::{Component, Path};

use crate::{CoreError, CoreResult};

/// Namespace for building validated object/file storage keys.
pub struct StorageKeys;

impl StorageKeys {
    /// Returns the root prefix for all assets belonging to `video_id` (`videos/{video_id}/`).
    pub fn video_root(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/"))
    }

    /// Returns the raw upload prefix for `video_id` (`videos/{video_id}/raw/`).
    pub fn raw_prefix(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/raw/"))
    }

    /// Returns the CMAF packaged output prefix for `video_id` (`videos/{video_id}/cmaf/`).
    pub fn cmaf_prefix(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/cmaf/"))
    }

    /// Returns the distributed chunk intermediate prefix for `video_id` (`videos/{video_id}/tmp_chunks/`).
    pub fn chunk_tmp_prefix(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/tmp_chunks/"))
    }

    /// Returns a validated distributed chunk intermediate key (`videos/{video_id}/tmp_chunks/{rel_path}`).
    pub fn chunk_intermediate(video_id: &str, rel_path: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        let normalized = validate_relative_path(rel_path)?;
        Ok(format!("videos/{video_id}/tmp_chunks/{normalized}"))
    }

    /// Returns the raw source object key (`videos/{video_id}/raw/source.{ext}`).
    pub fn raw_source(video_id: &str, ext: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        let clean_ext = ext.strip_prefix('.').unwrap_or(ext);
        validate_ext(clean_ext)?;
        Ok(format!("videos/{video_id}/raw/source.{clean_ext}"))
    }

    /// Returns the HLS master multivariant playlist key (`videos/{video_id}/cmaf/master.m3u8`).
    pub fn cmaf_master_hls(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/cmaf/master.m3u8"))
    }

    /// Returns the MPEG-DASH MPD manifest key (`videos/{video_id}/cmaf/manifest.mpd`).
    pub fn cmaf_manifest_dash(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/cmaf/manifest.mpd"))
    }

    /// Returns a validated CMAF artifact key (`videos/{video_id}/cmaf/{rel_path}`).
    pub fn cmaf_file(video_id: &str, rel_path: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        let normalized = validate_relative_path(rel_path)?;
        Ok(format!("videos/{video_id}/cmaf/{normalized}"))
    }

    /// Returns the poster thumbnail key (`videos/{video_id}/thumbnails/poster.jpg`).
    pub fn poster_thumbnail(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/thumbnails/poster.jpg"))
    }

    /// Returns the storyboard sprite sheet key (`videos/{video_id}/thumbnails/sprite.jpg`).
    pub fn storyboard_sprite(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/thumbnails/sprite.jpg"))
    }

    /// Returns the storyboard WebVTT cues key (`videos/{video_id}/thumbnails/storyboard.vtt`).
    pub fn storyboard_vtt(video_id: &str) -> CoreResult<String> {
        validate_id(video_id, "video_id")?;
        Ok(format!("videos/{video_id}/thumbnails/storyboard.vtt"))
    }

    /// Returns the staging key prefix/object for a resumable upload (`uploads/{upload_id}/staging`).
    pub fn upload_staging(upload_id: &str) -> CoreResult<String> {
        validate_id(upload_id, "upload_id")?;
        Ok(format!("uploads/{upload_id}/staging"))
    }

    /// Returns the staging root prefix for a resumable upload (`uploads/{upload_id}/`).
    pub fn upload_prefix(upload_id: &str) -> CoreResult<String> {
        validate_id(upload_id, "upload_id")?;
        Ok(format!("uploads/{upload_id}/"))
    }

    /// Returns the deterministic staged part object key (`uploads/{upload_id}/parts/{offset:020}`).
    pub fn upload_part(upload_id: &str, offset: u64) -> CoreResult<String> {
        validate_id(upload_id, "upload_id")?;
        Ok(format!("uploads/{upload_id}/parts/{offset:020}"))
    }

    /// Returns a lease-unique staged part object key (`uploads/{upload_id}/parts/{offset:020}-{writer_token}`).
    pub fn upload_part_unique(
        upload_id: &str,
        offset: u64,
        writer_token: &str,
    ) -> CoreResult<String> {
        validate_id(upload_id, "upload_id")?;
        validate_id(writer_token, "writer_token")?;
        Ok(format!(
            "uploads/{upload_id}/parts/{offset:020}-{writer_token}"
        ))
    }

    /// Validates a relative object path segment (rejecting traversal, empty segments, and control chars).
    pub fn validate_relative_path(rel_path: &str) -> CoreResult<String> {
        validate_relative_path(rel_path)
    }

    /// Validates an ABR profile name used in staging filenames (`video_{profile}.mp4`, `concat_{profile}.txt`).
    pub fn validate_profile_segment(profile_name: &str) -> CoreResult<&str> {
        let trimmed = profile_name.trim();
        if trimmed.is_empty()
            || trimmed.len() > 64
            || trimmed == "."
            || trimmed == ".."
            || trimmed.contains("..")
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(CoreError::Validation(format!(
                "invalid ABR profile name '{profile_name}'"
            )));
        }
        Ok(trimmed)
    }

    /// Returns the staging object key for a presigned direct-to-object-store upload (`uploads/{upload_id}/presigned`).
    pub fn upload_presigned(upload_id: &str) -> CoreResult<String> {
        validate_id(upload_id, "upload_id")?;
        Ok(format!("uploads/{upload_id}/presigned"))
    }
}

fn has_forbidden_url_or_control_chars(value: &str) -> bool {
    value.bytes().any(|b| {
        matches!(b, b'\\' | b'?' | b'#' | b'&' | b'=')
            || b.is_ascii_whitespace()
            || b.is_ascii_control()
    }) || value.chars().any(char::is_whitespace)
}

fn validate_id(value: &str, field: &str) -> CoreResult<()> {
    if value.is_empty() {
        return Err(CoreError::Validation(format!("{field} cannot be empty")));
    }
    if value == "."
        || value.contains('/')
        || value.contains(':')
        || value.contains("..")
        || has_forbidden_url_or_control_chars(value)
    {
        return Err(CoreError::Validation(format!(
            "{field} contains forbidden path characters: '{value}'"
        )));
    }
    Ok(())
}

fn validate_ext(ext: &str) -> CoreResult<()> {
    if ext.is_empty() {
        return Err(CoreError::Validation(
            "file extension cannot be empty".into(),
        ));
    }
    if ext == "."
        || ext.contains('.')
        || ext.contains('/')
        || has_forbidden_url_or_control_chars(ext)
    {
        return Err(CoreError::Validation(format!(
            "file extension contains forbidden characters: '{ext}'"
        )));
    }
    Ok(())
}

fn validate_relative_path(rel_path: &str) -> CoreResult<String> {
    if rel_path.is_empty() {
        return Err(CoreError::Validation(
            "relative path cannot be empty".into(),
        ));
    }
    if rel_path.starts_with('/') || has_forbidden_url_or_control_chars(rel_path) {
        return Err(CoreError::Validation(format!(
            "relative path contains forbidden characters: '{rel_path}'"
        )));
    }

    let mut segments = Vec::new();
    for component in Path::new(rel_path).components() {
        match component {
            Component::Normal(seg) => {
                let s = seg.to_str().ok_or_else(|| {
                    CoreError::Validation("relative path contains non-UTF-8 characters".into())
                })?;
                if s.contains("..") {
                    return Err(CoreError::Validation(format!(
                        "relative path contains '..': '{rel_path}'"
                    )));
                }
                segments.push(s);
            }
            Component::ParentDir
            | Component::RootDir
            | Component::Prefix(_)
            | Component::CurDir => {
                return Err(CoreError::Validation(format!(
                    "relative path contains disallowed component: '{rel_path}'"
                )));
            }
        }
    }

    if segments.is_empty() {
        return Err(CoreError::Validation(
            "relative path resolved to zero segments".into(),
        ));
    }

    Ok(segments.join("/"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_keys_reject_traversal_segments() {
        assert!(StorageKeys::cmaf_file("../etc", "passwd").is_err());
        assert!(StorageKeys::cmaf_file("vid_1", "../secret").is_err());
        assert_eq!(
            StorageKeys::cmaf_master_hls("vid_1").unwrap(),
            "videos/vid_1/cmaf/master.m3u8"
        );
    }

    #[test]
    fn storage_keys_build_all_expected_paths() {
        assert_eq!(StorageKeys::video_root("vid_1").unwrap(), "videos/vid_1/");
        assert_eq!(
            StorageKeys::raw_prefix("vid_1").unwrap(),
            "videos/vid_1/raw/"
        );
        assert_eq!(
            StorageKeys::cmaf_prefix("vid_1").unwrap(),
            "videos/vid_1/cmaf/"
        );
        assert_eq!(
            StorageKeys::raw_source("vid_1", "mp4").unwrap(),
            "videos/vid_1/raw/source.mp4"
        );
        assert_eq!(
            StorageKeys::raw_source("vid_1", ".mov").unwrap(),
            "videos/vid_1/raw/source.mov"
        );
        assert_eq!(
            StorageKeys::cmaf_manifest_dash("vid_1").unwrap(),
            "videos/vid_1/cmaf/manifest.mpd"
        );
        assert_eq!(
            StorageKeys::cmaf_file("vid_1", "v_720p/seg_00001.m4s").unwrap(),
            "videos/vid_1/cmaf/v_720p/seg_00001.m4s"
        );
        assert_eq!(
            StorageKeys::chunk_tmp_prefix("vid_1").unwrap(),
            "videos/vid_1/tmp_chunks/"
        );
        assert_eq!(
            StorageKeys::chunk_intermediate("vid_1", "out_0001/video_720p.mp4").unwrap(),
            "videos/vid_1/tmp_chunks/out_0001/video_720p.mp4"
        );
        assert!(StorageKeys::chunk_intermediate("vid_1", "../secret").is_err());
        assert!(StorageKeys::chunk_intermediate("../vid_1", "chunk_0000.mkv").is_err());
        assert_eq!(
            StorageKeys::poster_thumbnail("vid_1").unwrap(),
            "videos/vid_1/thumbnails/poster.jpg"
        );
        assert_eq!(
            StorageKeys::storyboard_sprite("vid_1").unwrap(),
            "videos/vid_1/thumbnails/sprite.jpg"
        );
        assert_eq!(
            StorageKeys::storyboard_vtt("vid_1").unwrap(),
            "videos/vid_1/thumbnails/storyboard.vtt"
        );
        assert_eq!(
            StorageKeys::upload_staging("up_1").unwrap(),
            "uploads/up_1/staging"
        );
        assert_eq!(StorageKeys::upload_prefix("up_1").unwrap(), "uploads/up_1/");
        assert_eq!(
            StorageKeys::upload_part("up_1", 1024).unwrap(),
            "uploads/up_1/parts/00000000000000001024"
        );
        assert_eq!(
            StorageKeys::upload_part_unique("up_1", 1024, "tok_abc").unwrap(),
            "uploads/up_1/parts/00000000000000001024-tok_abc"
        );
        assert_eq!(
            StorageKeys::upload_presigned("up_1").unwrap(),
            "uploads/up_1/presigned"
        );
    }

    #[test]
    fn storage_keys_reject_empty_slashes_backslashes_and_dot_segments() {
        for bad_id in [
            "",
            ".",
            "..",
            "a/b",
            "a\\b",
            "vid..1",
            "vid\0",
            "vid?exp=1",
            "vid#frag",
            "vid&x=1",
            "vid=1",
            "vid 1",
            "vid\n1",
            "vid\x1f1",
            "vid:1",
        ] {
            assert!(matches!(
                StorageKeys::video_root(bad_id),
                Err(CoreError::Validation(_))
            ));
            assert!(matches!(
                StorageKeys::cmaf_master_hls(bad_id),
                Err(CoreError::Validation(_))
            ));
            assert!(matches!(
                StorageKeys::cmaf_manifest_dash(bad_id),
                Err(CoreError::Validation(_))
            ));
            assert!(matches!(
                StorageKeys::poster_thumbnail(bad_id),
                Err(CoreError::Validation(_))
            ));
            assert!(matches!(
                StorageKeys::storyboard_sprite(bad_id),
                Err(CoreError::Validation(_))
            ));
            assert!(matches!(
                StorageKeys::storyboard_vtt(bad_id),
                Err(CoreError::Validation(_))
            ));
            assert!(matches!(
                StorageKeys::upload_staging(bad_id),
                Err(CoreError::Validation(_))
            ));
            assert!(matches!(
                StorageKeys::raw_source(bad_id, "mp4"),
                Err(CoreError::Validation(_))
            ));
        }

        for bad_rel in [
            "",
            "/etc/passwd",
            "\\windows\\system32",
            "v_720p/../../secret",
            "./v_720p/init.mp4",
            "v_720p\\init.mp4",
            "foo..bar",
            "v_360p/seg?exp=9999.m4s",
            "v_360p/seg#frag.m4s",
            "v_360p/seg&a=1.m4s",
            "v_360p/seg=1.m4s",
            "v_360p/seg 1.m4s",
            "v_360p/seg\r\n.m4s",
            "v_360p/seg\x7f.m4s",
        ] {
            assert!(matches!(
                StorageKeys::cmaf_file("vid_1", bad_rel),
                Err(CoreError::Validation(_))
            ));
        }

        for bad_ext in ["", ".", "..", "mp4/exe", "mp4\\exe", "tar.gz", "mp 4"] {
            assert!(matches!(
                StorageKeys::raw_source("vid_1", bad_ext),
                Err(CoreError::Validation(_))
            ));
        }
    }
}
