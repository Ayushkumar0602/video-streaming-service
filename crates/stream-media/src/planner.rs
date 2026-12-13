//! Pure, zero-I/O ABR ladder planning (no-upscale, portrait/landscape, even dimensions, GOP math).

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use stream_core::{AbrProfile, CoreError, CoreResult, MediaProbe, TranscoderConfig};

/// Single planned ABR encoding rung with aspect-preserving even output dimensions and GOP size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedRung {
    pub profile: AbrProfile,
    pub target_width: u32,
    pub target_height: u32,
    pub gop_frames: u32,
}

/// Complete ABR transcode plan derived from a [`MediaProbe`] and configured [`AbrProfile`]s.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbrPlan {
    pub rungs: Vec<PlannedRung>,
    pub target_fps: u32,
    #[serde(default)]
    pub target_fps_rational: Option<(u32, u32)>,
    #[serde(default)]
    pub max_fps: Option<u32>,
    pub include_audio: bool,
    pub segment_duration_secs: u32,
}

impl AbrPlan {
    /// Returns the exact planned output frame rate as `f64`, preserving rational NTSC rates
    /// (`24000/1001`, `30000/1001`, `60000/1001`) when available.
    pub fn effective_fps(&self) -> f64 {
        match self.target_fps_rational {
            Some((num, den)) if num > 0 && den > 0 => f64::from(num) / f64::from(den),
            _ => f64::from(self.target_fps),
        }
    }

    /// Formats the planned output frame rate as an FFmpeg `-r` / `fps=` rational or integer string.
    pub fn ffmpeg_fps_arg(&self) -> String {
        match self.target_fps_rational {
            Some((num, 1)) if num > 0 => num.to_string(),
            Some((num, den)) if num > 0 && den > 1 => format!("{num}/{den}"),
            _ => self.target_fps.to_string(),
        }
    }
}

/// Pure domain service computing a no-upscale ABR ladder from probed media geometry.
#[derive(Debug, Clone, Copy, Default)]
pub struct AbrLadderPlanner;

/// Optional deep codec/rate/GOP metadata inspected before permitting `-c copy` remux.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct RemuxConstraints {
    /// H.264 level scaled by 10 (`40` = L4.0, `41` = L4.1, `42` = L4.2, `51` = L5.1).
    pub h264_level: Option<u32>,
    /// Source video stream bitrate in kbps (or estimated total container bitrate fallback).
    pub video_bitrate_kbps: Option<u32>,
    /// Source average GOP duration in seconds (between keyframes).
    pub avg_gop_secs: Option<f64>,
}

/// Returns `true` when `rung` matches the exact unrotated source resolution and compatible
/// H.264 (`yuv420p`) + AAC (or silent) streams, allowing lossless `-c copy` remux instead of re-encoding.
pub fn can_remux_compatible_rung(probe: &MediaProbe, rung: &PlannedRung) -> bool {
    if probe.rotation_deg.rem_euclid(360) != 0 {
        return false;
    }
    let video_ok = probe.video_codec.eq_ignore_ascii_case("h264")
        || probe.video_codec.eq_ignore_ascii_case("avc1");
    if !video_ok {
        return false;
    }
    if probe.pix_fmt.as_deref() != Some("yuv420p") {
        return false;
    }
    if probe.has_audio
        && !probe
            .audio_codec
            .as_deref()
            .is_some_and(|a| a.eq_ignore_ascii_case("aac"))
    {
        return false;
    }
    rung.profile.codec == stream_core::Codec::H264
        && rung.target_width == probe.width
        && rung.target_height == probe.height
        && rung.target_width == probe.display_width
        && rung.target_height == probe.display_height
}

/// Enforces `can_remux_compatible_rung` plus deep H.264 level (`<= 42`), source bitrate
/// (`<= rung.profile.maxrate_kbps`), and GOP duration (`<= segment_duration_secs`) checks,
/// failing closed when `constraints` or required probe metrics are missing.
pub fn can_remux_compatible_rung_with_constraints(
    probe: &MediaProbe,
    rung: &PlannedRung,
    constraints: Option<RemuxConstraints>,
    segment_duration_secs: u32,
) -> bool {
    if !can_remux_compatible_rung(probe, rung) || segment_duration_secs == 0 {
        return false;
    }
    let Some(c) = constraints else {
        return false;
    };
    let Some(lvl) = c.h264_level else {
        return false;
    };
    if lvl == 0 || lvl > 42 {
        return false;
    }
    let Some(kbps) = c.video_bitrate_kbps else {
        return false;
    };
    if kbps == 0 || kbps > rung.profile.maxrate_kbps {
        return false;
    }
    let seg_secs = f64::from(segment_duration_secs);
    match c.avg_gop_secs {
        Some(gop) if gop.is_finite() && gop > 0.0 => {
            if gop > seg_secs {
                return false;
            }
        }
        Some(_) => return false,
        None => {
            // Fail closed when video duration is unknown or long enough to span multiple segments.
            if !probe.duration_secs.is_finite() || probe.duration_secs > seg_secs {
                return false;
            }
        }
    }
    true
}

impl AbrLadderPlanner {
    /// Plans an ABR ladder using `segment_duration_secs`, `keyframe_interval_secs`, and `max_fps` from `cfg`.
    pub fn plan(
        probe: &MediaProbe,
        profiles: &[AbrProfile],
        cfg: &TranscoderConfig,
    ) -> CoreResult<AbrPlan> {
        Self::plan_from_params_with_max_fps(
            probe,
            profiles,
            cfg.segment_duration_secs,
            cfg.keyframe_interval_secs,
            cfg.max_fps,
        )
    }

    /// Plans an ABR ladder from explicit segment and keyframe interval durations.
    pub fn plan_from_params(
        probe: &MediaProbe,
        profiles: &[AbrProfile],
        segment_duration_secs: u32,
        keyframe_interval_secs: u32,
    ) -> CoreResult<AbrPlan> {
        Self::plan_from_params_with_max_fps(
            probe,
            profiles,
            segment_duration_secs,
            keyframe_interval_secs,
            None,
        )
    }

    /// Plans an ABR ladder from explicit segment duration, keyframe interval, and optional `max_fps` cap.
    pub fn plan_from_params_with_max_fps(
        probe: &MediaProbe,
        profiles: &[AbrProfile],
        segment_duration_secs: u32,
        keyframe_interval_secs: u32,
        max_fps: Option<u32>,
    ) -> CoreResult<AbrPlan> {
        validate_inputs(
            probe,
            profiles,
            segment_duration_secs,
            keyframe_interval_secs,
            max_fps,
        )?;

        let base_fps = if probe.fps.is_finite() && probe.fps > 0.0 {
            probe.fps.clamp(15.0, 60.0)
        } else {
            30.0
        };
        let effective_fps = match max_fps {
            Some(cap) => base_fps.min(f64::from(cap)),
            None => base_fps,
        };
        let target_fps_rational = resolve_rational_fps(effective_fps);
        let exact_fps = f64::from(target_fps_rational.0) / f64::from(target_fps_rational.1);
        let target_fps = exact_fps.round().max(1.0) as u32;
        let raw_gop = (exact_fps * f64::from(keyframe_interval_secs)).round();
        if !raw_gop.is_finite() || raw_gop < 1.0 || raw_gop > f64::from(u32::MAX) {
            return Err(CoreError::Validation(
                "gop_frames overflows u32 for keyframe_interval_secs".to_string(),
            ));
        }
        let gop_frames = raw_gop as u32;

        let short_edge = probe.display_width.min(probe.display_height);
        let mut matched: Vec<&AbrProfile> = profiles
            .iter()
            .filter(|p| p.max_height <= short_edge)
            .collect();

        matched.sort_by(|a, b| {
            b.max_height
                .cmp(&a.max_height)
                .then_with(|| b.maxrate_kbps.cmp(&a.maxrate_kbps))
        });

        let mut seen_names = HashSet::new();
        let mut seen_heights = HashSet::new();
        matched.retain(|p| seen_names.insert(p.name.as_str()) && seen_heights.insert(p.max_height));

        let rungs = if matched.is_empty() {
            let lowest = profiles
                .iter()
                .min_by(|a, b| {
                    a.max_height
                        .cmp(&b.max_height)
                        .then_with(|| a.maxrate_kbps.cmp(&b.maxrate_kbps))
                })
                .expect("profiles validated non-empty");
            vec![PlannedRung {
                profile: lowest.clone(),
                target_width: make_even(probe.display_width),
                target_height: make_even(probe.display_height),
                gop_frames,
            }]
        } else {
            matched
                .into_iter()
                .map(|profile| {
                    let (target_width, target_height) = compute_rung_dimensions(
                        probe.display_width,
                        probe.display_height,
                        profile.max_height,
                    );
                    PlannedRung {
                        profile: profile.clone(),
                        target_width,
                        target_height,
                        gop_frames,
                    }
                })
                .collect()
        };

        Ok(AbrPlan {
            rungs,
            target_fps,
            target_fps_rational: Some(target_fps_rational),
            max_fps,
            include_audio: probe.has_audio,
            segment_duration_secs,
        })
    }
}

fn validate_inputs(
    probe: &MediaProbe,
    profiles: &[AbrProfile],
    segment_duration_secs: u32,
    keyframe_interval_secs: u32,
    max_fps: Option<u32>,
) -> CoreResult<()> {
    stream_core::validate_max_fps(max_fps)?;
    if profiles.is_empty() {
        return Err(CoreError::Validation(
            "at least one ABR profile is required".to_string(),
        ));
    }
    for profile in profiles {
        stream_core::StorageKeys::validate_profile_segment(&profile.name)?;
        if profile.max_height == 0 {
            return Err(CoreError::Validation(
                "ABR profile max_height must be greater than 0".to_string(),
            ));
        }
    }
    if probe.display_width == 0 || probe.display_height == 0 {
        return Err(CoreError::Validation(
            "probe display dimensions must be greater than 0".to_string(),
        ));
    }
    if segment_duration_secs == 0 || keyframe_interval_secs == 0 {
        return Err(CoreError::Validation(
            "segment_duration_secs and keyframe_interval_secs must be greater than 0".to_string(),
        ));
    }
    if !segment_duration_secs.is_multiple_of(keyframe_interval_secs) {
        return Err(CoreError::Validation(format!(
            "segment_duration_secs ({segment_duration_secs}) must be a multiple of keyframe_interval_secs ({keyframe_interval_secs})"
        )));
    }
    Ok(())
}

fn compute_rung_dimensions(
    display_width: u32,
    display_height: u32,
    rung_short_edge: u32,
) -> (u32, u32) {
    let short = make_even(rung_short_edge);
    if display_width >= display_height {
        let target_height = short;
        let scaled_width = ((display_width as f64) * (target_height as f64)
            / (display_height as f64))
            .round() as u32;
        (make_even(scaled_width), target_height)
    } else {
        let target_width = short;
        let scaled_height = ((display_height as f64) * (target_width as f64)
            / (display_width as f64))
            .round() as u32;
        (target_width, make_even(scaled_height))
    }
}

fn make_even(value: u32) -> u32 {
    // Round down to an even pixel count (clamped to >= 2) so encoders never receive odd dimensions
    // and tiny odd sources are never upscaled past their source resolution.
    (value & !1).max(2)
}

fn gcd_u32(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a.max(1)
}

fn resolve_rational_fps(fps: f64) -> (u32, u32) {
    for ntsc_num in 15u32..=60 {
        let exact = (f64::from(ntsc_num) * 1000.0) / 1001.0;
        if (fps - exact).abs() <= 0.002 {
            return (ntsc_num * 1000, 1001);
        }
    }
    let rounded = fps.round();
    if (fps - rounded).abs() <= 1e-4 && rounded >= 1.0 {
        return (rounded as u32, 1);
    }
    let scaled = (fps * 1000.0).round().max(1000.0) as u32;
    let g = gcd_u32(scaled, 1000);
    (scaled / g, 1000 / g)
}

#[cfg(test)]
mod remux_tests {
    use super::*;
    use stream_core::built_in_profiles;

    #[test]
    fn can_remux_compatible_rung_only_for_unrotated_exact_h264_aac() {
        let profiles = built_in_profiles();
        let probe = MediaProbe {
            width: 1280,
            height: 720,
            rotation_deg: 0,
            display_width: 1280,
            display_height: 720,
            fps: 30.0,
            duration_secs: 10.0,
            has_audio: true,
            video_codec: "h264".into(),
            audio_codec: Some("aac".into()),
            pix_fmt: Some("yuv420p".into()),
        };
        let plan = AbrLadderPlanner::plan_from_params(&probe, &profiles, 4, 2).unwrap();
        let top = plan.rungs.first().unwrap();
        assert!(can_remux_compatible_rung(&probe, top));

        let mut rotated = probe.clone();
        rotated.rotation_deg = 90;
        assert!(!can_remux_compatible_rung(&rotated, top));

        let mut hevc = probe.clone();
        hevc.video_codec = "hevc".into();
        assert!(!can_remux_compatible_rung(&hevc, top));

        let mut opus_audio = probe.clone();
        opus_audio.audio_codec = Some("opus".into());
        assert!(!can_remux_compatible_rung(&opus_audio, top));

        let mut ten_bit = probe.clone();
        ten_bit.pix_fmt = Some("yuv420p10le".into());
        assert!(!can_remux_compatible_rung(&ten_bit, top));

        let mut full_range = probe.clone();
        full_range.pix_fmt = Some("yuvj420p".into());
        assert!(!can_remux_compatible_rung(&full_range, top));

        let mut unknown_pix = probe.clone();
        unknown_pix.pix_fmt = None;
        assert!(!can_remux_compatible_rung(&unknown_pix, top));

        assert!(can_remux_compatible_rung_with_constraints(
            &probe,
            top,
            Some(RemuxConstraints {
                h264_level: Some(41),
                video_bitrate_kbps: Some(top.profile.maxrate_kbps),
                avg_gop_secs: Some(4.0),
            }),
            4,
        ));
        assert!(!can_remux_compatible_rung_with_constraints(
            &probe,
            top,
            Some(RemuxConstraints {
                h264_level: Some(51),
                video_bitrate_kbps: Some(top.profile.maxrate_kbps),
                avg_gop_secs: Some(4.0),
            }),
            4,
        ));
        assert!(!can_remux_compatible_rung_with_constraints(
            &probe,
            top,
            Some(RemuxConstraints {
                h264_level: Some(41),
                video_bitrate_kbps: Some(top.profile.maxrate_kbps + 1),
                avg_gop_secs: Some(4.0),
            }),
            4,
        ));
        assert!(!can_remux_compatible_rung_with_constraints(
            &probe,
            top,
            Some(RemuxConstraints {
                h264_level: Some(41),
                video_bitrate_kbps: Some(top.profile.maxrate_kbps),
                avg_gop_secs: Some(8.5),
            }),
            4,
        ));
    }

    #[test]
    fn planner_rejects_traversal_profile_names_and_remux_fails_closed_on_missing_constraints() {
        let profiles = built_in_profiles();
        let probe_1080 = MediaProbe {
            width: 1920,
            height: 1080,
            rotation_deg: 0,
            display_width: 1920,
            display_height: 1080,
            fps: 29.97,
            duration_secs: 30.0,
            has_audio: true,
            video_codec: "h264".into(),
            audio_codec: Some("aac".into()),
            pix_fmt: Some("yuv420p".into()),
        };

        let mut bad_prof = profiles[0].clone();
        bad_prof.name = "../escape".into();
        let err = AbrLadderPlanner::plan_from_params(&probe_1080, &[bad_prof], 4, 2).unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));

        let plan_1080 = AbrLadderPlanner::plan_from_params(&probe_1080, &profiles, 4, 2).unwrap();
        let top_1080 = plan_1080.rungs.first().unwrap();

        // Missing constraints or missing required metrics on >segment_duration video must fail closed.
        assert!(!can_remux_compatible_rung_with_constraints(
            &probe_1080,
            top_1080,
            None,
            4,
        ));
        assert!(!can_remux_compatible_rung_with_constraints(
            &probe_1080,
            top_1080,
            Some(RemuxConstraints {
                h264_level: None,
                video_bitrate_kbps: Some(4500),
                avg_gop_secs: Some(2.0),
            }),
            4,
        ));
        assert!(!can_remux_compatible_rung_with_constraints(
            &probe_1080,
            top_1080,
            Some(RemuxConstraints {
                h264_level: Some(40),
                video_bitrate_kbps: None,
                avg_gop_secs: Some(2.0),
            }),
            4,
        ));
        assert!(!can_remux_compatible_rung_with_constraints(
            &probe_1080,
            top_1080,
            Some(RemuxConstraints {
                h264_level: Some(40),
                video_bitrate_kbps: Some(4500),
                avg_gop_secs: None,
            }),
            4,
        ));

        // Short single-segment video (duration <= segment_duration_secs) with avg_gop_secs: None is safe.
        let mut short_1080 = probe_1080.clone();
        short_1080.duration_secs = 3.0;
        assert!(can_remux_compatible_rung_with_constraints(
            &short_1080,
            top_1080,
            Some(RemuxConstraints {
                h264_level: Some(40),
                video_bitrate_kbps: Some(4500),
                avg_gop_secs: None,
            }),
            4,
        ));

        // Compliant constrained 1080p input still remuxes.
        assert!(can_remux_compatible_rung_with_constraints(
            &probe_1080,
            top_1080,
            Some(RemuxConstraints {
                h264_level: Some(42),
                video_bitrate_kbps: Some(top_1080.profile.maxrate_kbps),
                avg_gop_secs: Some(4.0),
            }),
            4,
        ));
    }
}
