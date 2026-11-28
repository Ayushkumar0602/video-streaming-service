# Stage 3: Media Probe, ABR Planner & FFmpeg Transcoder Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the media inspection, pure ABR ladder planning, and hardware-aware FFmpeg transcoding components in `stream-media` with full edge-case handling (rotation metadata, VFR, odd dimensions, audio-less sources, progress streaming, and child process cancellation).

**Architecture:** `AbrLadderPlanner` is a pure, deterministic domain service (zero I/O) separating ladder math from process execution. `FfprobeInspector` extracts canonical `MediaProbe` values (including display-matrix rotation). `FfmpegTranscoder` executes a single-decode multi-output filtergraph as an isolated child process with `-progress pipe:1`, `CancellationToken` kill-on-cancel, and deterministic temp cleanup.

**Tech Stack:** Rust 2021, `tokio::process`, `tokio-util` (`CancellationToken`), `serde_json`, `stream-core`, external `ffmpeg` / `ffprobe` binaries.

**Spec:** [2026-11-28-video-streaming-service-design.md](../../superpowers/specs/2026-11-28-video-streaming-service-design.md)

## Global Constraints
- Must decode input video **once** per transcode job (`split=N` filtergraph) rather than spawning N separate FFmpeg processes per video.
- Must strictly apply the **no-upscale rule**: never generate a rung taller than `source_display_short_edge` (for landscape `display_height`, for portrait `display_width`).
- Every output video rung MUST enforce constant frame rate (`-fps_mode cfr`), even mod-2 pixel dimensions (`-2`), `yuv420p`, and locked 2-second IDR keyframes (`-g {gop}`, `-keyint_min {gop}`, `-sc_threshold 0`, `-flags +cgop`).
- Malformed/corrupt media must fail cleanly with stderr snippet without crashing the Rust worker process.
- MVP encodes strictly **H.264 + AAC**.

## Review Focus
- **Smartphone portrait video (`1920x1080` stored with `rotation: 90` or `-90`):** Raw width/height look landscape, but display size is `1080x1920`. `FfprobeInspector` MUST compute `display_width` and `display_height`, and `AbrLadderPlanner` MUST scale along the short edge (`1080`) so portrait videos produce `1080x1920`, `720x1280`, `480x854`, `360x640` instead of squashing or skipping rungs.
- **Odd input dimensions (e.g., `1081x723`) or non-16:9 aspect ratios:** Scaling must use `scale=-2:H` (landscape) or `scale=W:-2` (portrait) so every encoded dimension is divisible by 2 for `yuv420p`.
- **Audio-less video (screen recordings, muted clips):** `has_audio = false` must omit audio encoding/mapping cleanly without failing FFmpeg (`Stream specifier ':a' matches no streams`).
- **Variable Frame Rate (VFR) screen recordings / mobile clips (`r_frame_rate` vs `avg_frame_rate` anomaly like `90000/1`):** Clamp target CFR FPS safely (`15.0..=60.0`, default fallback `30`) and pass `-fflags +genpts -fps_mode cfr -r {fps} -avoid_negative_ts make_zero`.
- **Subprocess kill on `DELETE` cancellation:** Dropping or cancelling `CancellationToken` must send `SIGKILL` (`child.kill().await`) and delete `{work_dir}` immediately, preventing orphan `ffmpeg` processes consuming CPU.

---

### Task 1: `FfprobeInspector` & Hardware Encoder Capability Detector

**Files:**
- Modify: `Cargo.toml` (add `crates/stream-media` member)
- Create: `crates/stream-media/Cargo.toml`
- Create: `crates/stream-media/src/lib.rs`
- Create: `crates/stream-media/src/probe.rs`
- Create: `crates/stream-media/src/hw.rs`
- Create: `crates/stream-media/tests/probe_tests.rs`

**Interfaces:**
- Consumes: `stream_core::{MediaInspector, MediaProbe, AccelMode, CoreError, CoreResult}`
- Produces:
  - `pub struct FfprobeInspector` (`impl MediaInspector`) with `pub fn parse_ffprobe_json(json: &str) -> CoreResult<MediaProbe>`
  - `pub enum DetectedEncoder { VideoToolbox, Nvenc, Qsv, Vaapi, Libx264 }`
  - `pub async fn detect_capabilities(accel: AccelMode, packager: PackagerMode) -> MediaCapabilities`

- [ ] **Step 1: Write failing unit tests for `parse_ffprobe_json` (rotation, VFR, no-audio, zero-duration) in `crates/stream-media/tests/probe_tests.rs`**

```rust
#[test]
fn parse_ffprobe_detects_portrait_display_matrix_and_missing_audio() {
    let sample = r#"{
      "format": { "duration": "12.5" },
      "streams": [
        {
          "codec_type": "video",
          "codec_name": "h264",
          "width": 1920,
          "height": 1080,
          "avg_frame_rate": "30000/1001",
          "side_data_list": [{ "side_data_type": "Display Matrix", "rotation": -90 }]
        }
      ]
    }"#;
    let probe = FfprobeInspector::parse_ffprobe_json(sample).unwrap();
    assert_eq!(probe.display_width, 1080);
    assert_eq!(probe.display_height, 1920);
    assert!(!probe.has_audio);
    assert!((probe.fps - 29.97).abs() < 0.05);
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-media`
Expected: FAIL

- [ ] **Step 3: Implement `probe.rs` and `hw.rs`**
  - Parse `ffprobe -v quiet -print_format json -show_format -show_streams <input>` JSON; handle rotation from either `side_data_list[].rotation` or legacy `tags.rotate`; compute `display_width`/`display_height`; clamp abnormal FPS (`<= 0` or `> 120` → `30.0`); fail if no video stream or `duration <= 0.0`.
  - In `hw.rs`, run `ffmpeg -hide_banner -encoders` and check `which packager` (Shaka Packager) to populate `MediaCapabilities` used by `/healthz` and `FfmpegTranscoder`.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-media`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/stream-media
git commit -m "feat(media): add ffprobe JSON parser with rotation/audio detection and HW detector"
```

---

### Task 2: Pure `AbrLadderPlanner` (No-Upscale, Portrait/Landscape, GOP Math)

**Files:**
- Create: `crates/stream-media/src/planner.rs`
- Modify: `crates/stream-media/src/lib.rs`
- Create: `crates/stream-media/tests/planner_tests.rs`

**Interfaces:**
- Consumes: `stream_core::{AbrProfile, MediaProbe, TranscoderConfig, CoreResult}`
- Produces:
  - `pub struct PlannedRung { pub profile: AbrProfile, pub target_width: u32, pub target_height: u32, pub gop_frames: u32 }`
  - `pub struct AbrPlan { pub rungs: Vec<PlannedRung>, pub target_fps: u32, pub include_audio: bool, pub segment_duration_secs: u32 }`
  - `pub struct AbrLadderPlanner;` with `pub fn plan(probe: &MediaProbe, profiles: &[AbrProfile], cfg: &TranscoderConfig) -> CoreResult<AbrPlan>`

- [ ] **Step 1: Write failing planner tests in `crates/stream-media/tests/planner_tests.rs`**

```rust
#[test]
fn planner_never_upscales_and_guarantees_lowest_rung_for_tiny_sources() {
    let probe = test_probe(1280, 720, 30.0, true);
    let plan = AbrLadderPlanner::plan(&probe, &built_in_profiles(), &TranscoderConfig::default()).unwrap();
    let names: Vec<_> = plan.rungs.iter().map(|r| r.profile.name.as_str()).collect();
    assert_eq!(names, vec!["720p", "480p", "360p"]);
    assert_eq!(plan.rungs[0].gop_frames, 60);

    // Tiny 240p source should still produce 1 clean rung at source cap rather than empty plan
    let tiny = test_probe(426, 240, 24.0, false);
    let tiny_plan = AbrLadderPlanner::plan(&tiny, &built_in_profiles(), &TranscoderConfig::default()).unwrap();
    assert_eq!(tiny_plan.rungs.len(), 1);
    assert!(!tiny_plan.include_audio);
    assert_eq!(tiny_plan.rungs[0].target_height % 2, 0);
}

#[test]
fn planner_handles_portrait_and_odd_dimensions_with_even_outputs() {
    let portrait = test_probe(1081, 1921, 30.0, true);
    let plan = AbrLadderPlanner::plan(&portrait, &built_in_profiles(), &TranscoderConfig::default()).unwrap();
    for rung in &plan.rungs {
        assert!(rung.target_width < rung.target_height);
        assert_eq!(rung.target_width % 2, 0);
        assert_eq!(rung.target_height % 2, 0);
    }
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-media planner`
Expected: FAIL

- [ ] **Step 3: Implement `planner.rs`**
  - Compute `short_edge = probe.display_width.min(probe.display_height)` and keep profiles where `profile.max_height <= short_edge`. If none match (e.g., `240p` upload), emit a single fallback rung capped at rounded-even `(probe.display_width, probe.display_height)` using the lowest configured profile's rate settings.
  - Round `target_fps = probe.fps.round().clamp(15.0, 60.0) as u32`; `gop_frames = target_fps * cfg.keyframe_interval_secs`.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-media`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-media/src/planner.rs crates/stream-media/src/lib.rs crates/stream-media/tests/planner_tests.rs
git commit -m "feat(media): add pure AbrLadderPlanner with no-upscale and portrait/even math"
```

---

### Task 3: `FfmpegTranscoder` Command Builder, Progress Parser & Subprocess Execution

**Files:**
- Create: `crates/stream-media/src/transcoder.rs`
- Modify: `crates/stream-media/src/lib.rs`
- Create: `crates/stream-media/tests/transcoder_tests.rs`

**Interfaces:**
- Consumes: `stream_core::{TranscodeEngine, TranscodeRequest, TranscodeArtifacts, EncodedTrack, ProgressSink, CoreResult}`, `AbrPlan`, `DetectedEncoder`
- Produces: `pub struct FfmpegTranscoder` (`impl TranscodeEngine`) + pure `pub fn build_ffmpeg_args(...) -> Vec<String>` + `pub fn parse_progress_line(line: &str, total_duration_secs: f64) -> Option<u8>`

- [ ] **Step 1: Write failing command-builder & progress-parser tests in `crates/stream-media/tests/transcoder_tests.rs`**

```rust
#[test]
fn ffmpeg_args_enforce_single_decode_cfr_gop_and_omit_audio_when_absent() {
    let plan = test_plan_two_rungs_no_audio();
    let args = build_ffmpeg_args(
        Path::new("/tmp/in.mp4"),
        Path::new("/tmp/work"),
        &plan,
        DetectedEncoder::Libx264,
    );
    let joined = args.join(" ");
    assert!(joined.contains("-filter_complex"));
    assert!(joined.contains("split=2"));
    assert!(joined.contains("-sc_threshold 0"));
    assert!(joined.contains("-fps_mode cfr"));
    assert!(!joined.contains("-c:a"));
}

#[test]
fn progress_parser_computes_percentage_from_out_time_us() {
    assert_eq!(parse_progress_line("out_time_us=5000000", 10.0), Some(50));
    assert_eq!(parse_progress_line("progress=end", 10.0), Some(100));
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-media transcoder`
Expected: FAIL

- [ ] **Step 3: Implement `transcoder.rs`**
  - Build single-pass `ffmpeg` invocation emitting `{work_dir}/video_{profile}.mp4` (and `{work_dir}/audio.m4a` when `include_audio`), plus thumbnail extraction `ffmpeg -ss {duration * 0.10} -i ... -frames:v 1 -q:v 3 {work_dir}/poster.jpg`.
  - Map `DetectedEncoder`:
    - `VideoToolbox`: `h264_videotoolbox -b:v {maxrate*0.8}k -maxrate {maxrate}k -bufsize {bufsize}k`
    - `Nvenc`: `h264_nvenc -preset p4 -cq {crf} -maxrate {maxrate}k -bufsize {bufsize}k`
    - `Libx264`: `libx264 -preset veryfast -crf {crf} -maxrate {maxrate}k -bufsize {bufsize}k`
  - Spawn with `tokio::process::Command`, `kill_on_drop(true)`, stream `-progress pipe:1` to `ProgressSink`, race against `cancel.cancelled()` (`child.kill().await`), and return typed `CoreError::Media` with last 30 lines of stderr on non-zero exit.
  - Also include an `#[ignore]` live FFmpeg integration test (`cargo test -- --ignored` when `ffmpeg` is present) generating a 4-second `testsrc2`+`sine` clip and transcoding it.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-media`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-media
git commit -m "feat(media): implement FfmpegTranscoder with single-decode filtergraph and cancellation"
```
