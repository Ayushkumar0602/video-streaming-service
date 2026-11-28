# Stage 1: Workspace, Core Domain, SOLID Traits & Config Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Establish the Rust Cargo workspace and `stream-core` crate containing all domain types, video lifecycle state machine, layered `figment` configuration, typed errors, and SOLID port traits with zero infrastructure dependencies.

**Architecture:** `stream-core` is the pure inner hexagon (Dependency Inversion Principle): it defines DTOs, validation rules, and `#[async_trait]` port contracts (`StorageBackend`, `MetadataStore`, `JobQueue`, `TranscodeEngine`, `Packager`, `AuthPolicy`, `WebhookNotifier`). Outer adapter crates (`stream-storage`, `stream-metadata`, `stream-queue`, `stream-media`, `stream-api`, `stream-server`) depend only inward on `stream-core`.

**Tech Stack:** Rust 2021, `serde`, `figment` (0.10, `toml` + `env`), `thiserror`, `async-trait`, `uuid` (v7), `chrono`, `bytes`, `tokio` (for `AsyncRead` / `CancellationToken` types only).

**Spec:** [2026-11-28-video-streaming-service-design.md](../../superpowers/specs/2026-11-28-video-streaming-service-design.md)

## Global Constraints
- `stream-core` MUST NOT depend on `axum`, `sqlx`, `opendal`, `reqwest`, or `std::process::Command`.
- All volatile boundaries MUST be traits (`Send + Sync`) with `Arc<dyn Trait>` object safety.
- All IDs use time-ordered UUID v7 strings (`Uuid::now_v7().to_string()`).
- Config loads in precedence order: built-in defaults → `stream.toml` (if present or `--config` path) → `STREAM_*` environment variables (double underscore `__` nested separator, e.g., `STREAM_STORAGE__BACKEND=s3`).
- MVP video codec is strictly `Codec::H264` + `AudioCodec::Aac`, with `Codec::Av1` / `SourceType::LiveStream` reserved in enums for zero-rewrite future extension.

## Review Focus
- Invalid or conflicting `stream.toml` / env config (e.g., `segment_duration_secs = 5` with `keyframe_interval_secs = 2`, or `backend = "s3"` without `s3_bucket`) must fail fast at `AppConfig::validate()` with a descriptive error rather than panicking mid-job.
- Illegal state transitions (`ready -> uploading` or `deleted -> ready`) must be rejected by `VideoStatus::can_transition_to()` so late workers cannot resurrect deleted videos.
- Unknown profile names in `[transcoder].profiles` without matching `custom_profiles` must fail config validation at startup, not silently skip all rungs during transcoding.
- `max_upload_bytes == 0` or `max_concurrent_jobs == 0` must be rejected by config validation.
- Path/key helpers (`StorageKey::video_root`, `cmaf_manifest_key`) must sanitize/reject empty or `..`-containing `video_id` inputs to prevent directory traversal across all storage adapters.

---

### Task 1: Scaffold Cargo Workspace & `stream-core` Crate

**Files:**
- Create: `Cargo.toml`
- Create: `crates/stream-core/Cargo.toml`
- Create: `crates/stream-core/src/lib.rs`
- Create: `crates/stream-core/src/error.rs`

**Interfaces:**
- Produces:
  - `pub enum CoreError` (`NotFound`, `InvalidState`, `Validation`, `Conflict`, `Unauthorized`, `PayloadTooLarge`, `Storage`, `Database`, `Media`, `External`, `Cancelled`)
  - `pub type CoreResult<T> = Result<T, CoreError>;`

- [ ] **Step 1: Write the failing test in `crates/stream-core/src/error.rs` (`#[cfg(test)]`)**

```rust
#[test]
fn core_error_exposes_machine_codes() {
    let err = CoreError::NotFound("video_123".into());
    assert_eq!(err.code(), "not_found");
    let state_err = CoreError::InvalidState { from: "ready".into(), to: "uploading".into() };
    assert_eq!(state_err.code(), "invalid_state");
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p stream-core core_error_exposes_machine_codes`
Expected: FAIL (workspace/files do not exist yet)

- [ ] **Step 3: Create root `Cargo.toml`, `crates/stream-core/Cargo.toml`, `lib.rs`, and `error.rs`**
  - Define workspace members (`crates/stream-core`, plus placeholder/stub crates as each stage lands, or list only `crates/stream-core` initially and append members per stage so `cargo test --workspace` stays green at every commit).
  - Configure `[workspace.dependencies]` for `tokio`, `serde`, `serde_json`, `thiserror`, `async-trait`, `bytes`, `chrono`, `uuid`, `figment`, `tracing`, `tokio-util`.
  - Implement `CoreError` with `thiserror::Error` and `pub fn code(&self) -> &'static str`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test -p stream-core`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/stream-core/Cargo.toml crates/stream-core/src/lib.rs crates/stream-core/src/error.rs
git commit -m "chore: scaffold Cargo workspace and stream-core error types"
```

---

### Task 2: Domain Models, Lifecycle State Machine & Storage Key Value Objects

**Files:**
- Create: `crates/stream-core/src/domain.rs`
- Create: `crates/stream-core/src/keys.rs`
- Modify: `crates/stream-core/src/lib.rs`

**Interfaces:**
- Produces:
  - `pub enum SourceType { VodUpload, LiveStream }`
  - `pub enum ManifestMode { Vod, LiveSlidingWindow }`
  - `pub enum VideoStatus { Uploading, Queued, Processing, Ready, Failed, Deleted }` with `pub fn can_transition_to(&self, next: VideoStatus) -> bool`
  - `pub enum Codec { H264, Av1 }`
  - `pub enum AudioCodec { Aac }`
  - `pub struct AbrProfile { pub name: String, pub max_width: u32, pub max_height: u32, pub crf: u8, pub maxrate_kbps: u32, pub bufsize_kbps: u32, pub audio_kbps: u32, pub codec: Codec }`
  - `pub struct MediaProbe { pub width: u32, pub height: u32, pub rotation_deg: i32, pub display_width: u32, pub display_height: u32, pub fps: f64, pub duration_secs: f64, pub has_audio: bool, pub video_codec: String, pub audio_codec: Option<String> }`
  - `pub struct VideoAsset`, `pub struct Rendition`, `pub struct UploadSession`, `pub struct TranscodeJob`
  - `pub struct StorageKeys` with `raw_source(video_id, ext)`, `cmaf_master_hls(video_id)`, `cmaf_manifest_dash(video_id)`, `cmaf_file(video_id, rel_path)`, `poster_thumbnail(video_id)`, `upload_staging(upload_id)` (validating safe IDs with no `/`, `\`, or `..`).

- [ ] **Step 1: Write failing tests in `crates/stream-core/src/domain.rs` and `keys.rs`**

```rust
#[test]
fn video_status_state_machine_prevents_resurrection_after_delete() {
    assert!(VideoStatus::Uploading.can_transition_to(VideoStatus::Queued));
    assert!(VideoStatus::Queued.can_transition_to(VideoStatus::Processing));
    assert!(VideoStatus::Processing.can_transition_to(VideoStatus::Ready));
    assert!(VideoStatus::Processing.can_transition_to(VideoStatus::Deleted));
    assert!(!VideoStatus::Deleted.can_transition_to(VideoStatus::Ready));
    assert!(!VideoStatus::Ready.can_transition_to(VideoStatus::Uploading));
}

#[test]
fn storage_keys_reject_traversal_segments() {
    assert!(StorageKeys::cmaf_file("../etc", "passwd").is_err());
    assert!(StorageKeys::cmaf_file("vid_1", "../secret").is_err());
    assert_eq!(
        StorageKeys::cmaf_master_hls("vid_1").unwrap(),
        "videos/vid_1/cmaf/master.m3u8"
    );
}
```

- [ ] **Step 2: Run tests to verify failure**

Run: `cargo test -p stream-core`
Expected: FAIL with missing `domain` / `keys` modules

- [ ] **Step 3: Implement `domain.rs` and `keys.rs`**
  - Include `built_in_profiles()` returning `360p`, `480p`, `720p`, `1080p` exact spec parameters (`1080p: crf 21, maxrate 5000, bufsize 10000`, `720p: crf 22, maxrate 2800, bufsize 5600`, `480p: crf 23, maxrate 1400, bufsize 2800`, `360p: crf 24, maxrate 800, bufsize 1600`, `audio_kbps: 128`).
  - Enforce safe relative path validation in `StorageKeys::cmaf_file`: reject empty, leading `/`, `\`, or any `Component::ParentDir` (`..`).

- [ ] **Step 4: Run tests to verify pass**

Run: `cargo test -p stream-core`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-core/src/domain.rs crates/stream-core/src/keys.rs crates/stream-core/src/lib.rs
git commit -m "feat(core): add domain models, state machine, and safe storage keys"
```

---

### Task 3: Layered Configuration (`figment`) & Validation

**Files:**
- Create: `crates/stream-core/src/config.rs`
- Modify: `crates/stream-core/src/lib.rs`

**Interfaces:**
- Produces:
  - `pub struct AppConfig { pub server: ServerConfig, pub storage: StorageConfig, pub database: DatabaseConfig, pub transcoder: TranscoderConfig, pub webhooks: WebhookConfig }`
  - `pub enum ServerMode { All, Api, Worker }`
  - `pub enum StorageBackendKind { Local, S3 }`
  - `pub enum AccelMode { Auto, VideoToolbox, Nvenc, Qsv, Vaapi, Cpu }`
  - `pub enum PackagerMode { Auto, Shaka, Ffmpeg }`
  - `impl AppConfig { pub fn load(path: Option<&Path>) -> CoreResult<Self>; pub fn validate(&self) -> CoreResult<()>; pub fn resolve_profiles(&self) -> CoreResult<Vec<AbrProfile>>; }`

- [ ] **Step 1: Write failing config validation tests in `crates/stream-core/src/config.rs`**

```rust
#[test]
fn config_rejects_non_divisible_segment_and_keyframe_intervals() {
    let mut cfg = AppConfig::default();
    cfg.transcoder.segment_duration_secs = 5;
    cfg.transcoder.keyframe_interval_secs = 2;
    assert!(cfg.validate().is_err());
}

#[test]
fn config_rejects_s3_without_bucket_and_resolves_custom_profiles() {
    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::S3;
    cfg.storage.s3_bucket = None;
    assert!(cfg.validate().is_err());

    cfg.storage.backend = StorageBackendKind::Local;
    cfg.transcoder.profiles.push("540p".into());
    cfg.transcoder.custom_profiles.insert(
        "540p".into(),
        CustomProfileConfig { max_width: 960, max_height: 540, crf: 22, maxrate_kbps: 1800, audio_kbps: 128 },
    );
    assert!(cfg.validate().is_ok());
    assert_eq!(cfg.resolve_profiles().unwrap().len(), 5);
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-core config`
Expected: FAIL

- [ ] **Step 3: Implement `config.rs`**
  - Use `Figment::from(Serialized::defaults(AppConfig::default()))` → `.merge(Toml::file(path))` → `.merge(Env::prefixed("STREAM_").split("__"))`.
  - Validate: `port > 0`, `max_upload_bytes > 0`, `max_concurrent_jobs > 0`, `segment_duration_secs > 0`, `keyframe_interval_secs > 0`, `segment_duration_secs % keyframe_interval_secs == 0`, `s3_bucket` non-empty when `backend == S3`, `public_base_url` valid `http://`/`https://` prefix if set, and every entry in `profiles` resolves to built-in or `custom_profiles`.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-core`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-core/src/config.rs crates/stream-core/src/lib.rs
git commit -m "feat(core): add layered figment AppConfig with startup validation"
```

---

### Task 4: SOLID Port Traits (`ports.rs`)

**Files:**
- Create: `crates/stream-core/src/ports.rs`
- Modify: `crates/stream-core/src/lib.rs`

**Interfaces:**
- Produces (used by Stages 2–5):
  - `pub type BoxAsyncRead = Box<dyn tokio::io::AsyncRead + Send + Unpin>;`
  - `pub type ByteStream = std::pin::Pin<Box<dyn futures_core::Stream<Item = CoreResult<bytes::Bytes>> + Send>>;`
  - `#[async_trait] pub trait StorageBackend: Send + Sync`:
    - `put_stream(&self, key: &str, reader: BoxAsyncRead) -> CoreResult<u64>`
    - `put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()>`
    - `open_read(&self, key: &str, range: Option<RangeInclusive<u64>>) -> CoreResult<ByteStream>`
    - `stat(&self, key: &str) -> CoreResult<ObjectMeta>`
    - `delete_prefix(&self, prefix: &str) -> CoreResult<()>`
    - `init_upload(&self, upload_id: &str, target_key: &str) -> CoreResult<UploadHandle>`
    - `append_upload_chunk(&self, handle: &UploadHandle, offset: u64, reader: BoxAsyncRead) -> CoreResult<u64>`
    - `finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> CoreResult<()>`
    - `abort_upload(&self, handle: &UploadHandle) -> CoreResult<()>`
    - `public_url(&self, key: &str) -> Option<String>`
  - `#[async_trait] pub trait MetadataStore: Send + Sync` (CRUD + atomic `transition_video_status`, `update_upload_offset`, `save_renditions`, `list_videos`)
  - `#[async_trait] pub trait JobQueue: Send + Sync` (`enqueue`, `claim_next(worker_id, lease_secs)`, `heartbeat`, `complete`, `fail(job_id, error, retry_after_secs)`)
  - `#[async_trait] pub trait MediaInspector: Send + Sync` (`probe(&self, input_path: &Path) -> CoreResult<MediaProbe>`)
  - `#[async_trait] pub trait TranscodeEngine: Send + Sync` (`transcode(&self, req: TranscodeRequest, progress: ProgressSink, cancel: CancellationToken) -> CoreResult<TranscodeArtifacts>`)
  - `#[async_trait] pub trait Packager: Send + Sync` (`package(&self, req: PackageRequest, cancel: CancellationToken) -> CoreResult<PackageArtifacts>`)
  - `#[async_trait] pub trait AuthPolicy: Send + Sync` (`authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope>`) + `pub struct AllowAllAuthPolicy`
  - `#[async_trait] pub trait WebhookNotifier: Send + Sync` (`notify(&self, event: WebhookEvent) -> CoreResult<()>`) + `pub struct NoopWebhookNotifier`

- [ ] **Step 1: Write failing trait object-safety & default policy test in `crates/stream-core/src/ports.rs`**

```rust
#[tokio::test]
async fn default_auth_and_noop_webhook_are_object_safe() {
    let auth: Arc<dyn AuthPolicy> = Arc::new(AllowAllAuthPolicy);
    let hook: Arc<dyn WebhookNotifier> = Arc::new(NoopWebhookNotifier);
    assert!(auth.authorize(AuthContext::default()).await.is_ok());
    assert!(hook.notify(WebhookEvent::ready("vid_1", None)).await.is_ok());
}
```

- [ ] **Step 2: Run test to verify failure**

Run: `cargo test -p stream-core ports`
Expected: FAIL

- [ ] **Step 3: Implement `crates/stream-core/src/ports.rs`**
  - Define DTOs `ObjectMeta`, `UploadHandle`, `TranscodeRequest`, `TranscodeArtifacts`, `EncodedTrack`, `PackageRequest`, `PackageArtifacts`, `EncryptionSpec` (reserved `Option<EncryptionSpec>` for future DRM), `WebhookEvent`, `AuthContext`, `TenantScope`.

- [ ] **Step 4: Run test to verify pass**

Run: `cargo test -p stream-core`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add crates/stream-core/src/ports.rs crates/stream-core/src/lib.rs
git commit -m "feat(core): define SOLID port traits and future extension seams"
```
