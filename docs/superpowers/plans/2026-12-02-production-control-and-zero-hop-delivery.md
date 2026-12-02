# Production Control, Reliability & Zero-Hop Delivery Implementation Plan

> **For agentic workers:** Follow TDD (`cargo test` red -> green -> refactor) for each task, keeping functions modular and strictly avoiding credential leaks or security bypasses.

**Goal:** Resolve all identified bugs and playback latency/cost bottlenecks while giving developers complete live control over media profiles (`1440p`/`2160p`), per-video AES-128 encryption, zero-hop direct signed playlists (`direct_segment_uris` + short TTL + CloudFront prefix policies), full `RuntimePolicy`/`StorageProfile` persistence, manifest export fidelity, orphaned job recovery, and Admin UI controls.

**Architecture:** Additive SQLite (`0015`) and Postgres (`0008`) migrations store `videos.encryption_mode` and `runtime_policies.extras_json`; `EdgeUrlSigner` gains CloudFront Custom Policy prefix signing; `streams.rs` caches raw manifests and dynamically injects short-TTL direct signed segment URIs when `direct_segment_uris = true`; `manifest.rs` exports and persists the full live runtime snapshot; `web/admin` merges rather than clobbers fields and surfaces all knobs.

**Tech Stack:** Rust (`axum`, `sqlx`, `opendal`, `rsa`, `hmac`, `sha1`/`sha2`), SQLite/PostgreSQL, Vanilla JS/HTML (`web/admin`), `cargo test`.

**Spec:** [2026-12-02-production-control-and-zero-hop-delivery-design.md](file:///Users/ayushjaiswal/Desktop/video-streaming-service%20/docs/superpowers/specs/2026-12-02-production-control-and-zero-hop-delivery-design.md)

## Global Constraints
- Legacy compatibility: existing `videos`, `runtime_policies`, and `storage_profiles` rows without new columns/JSON keys deserialize cleanly via `NULL` / `DEFAULT '{}'` / `#[serde(default)]`.
- Security invariant: `/streams/{id}/encryption.key` NEVER bypasses `authorize_stream_access` / tenant checks and is NEVER rewritten onto CDN/S3 in HLS playlists.
- Zero stale credential leaks: manifests containing dynamic signed segment URIs must clamp `Cache-Control` `max-age <= min(60, ttl / 4)` (`private`) and invalidate immediately on policy updates.
- Never silently drop ECS/K8s/webhook/custom fields in Admin UI or `export_manifest`.

---

### Task 1: Core Domain, Profiles (`1440p`/`2160p`), `EdgeDeliveryPolicySpec` & `StorageProfile` Fields (`stream-core`)
- **Files:** `crates/stream-core/src/config.rs`, `crates/stream-core/src/domain.rs`, `crates/stream-core/src/manifest.rs`, `crates/stream-core/src/ports.rs`
- Add `encryption_mode: Option<String>` on `VideoAsset`.
- Add `1440p` and `2160p` to `built_in_profiles()`.
- Add `EdgeSigningMode::CloudFrontPrefix` (`cloudfront_prefix`).
- Add `EdgeDeliveryPolicySpec` (`edge_signing_mode: Option<String>`, `signed_url_ttl_secs: u64`, `cloudfront_prefix_bucket_secs: u64`), wire into `RuntimePolicySnapshot`, `RuntimePolicySpec`, and `PlatformManifestSpec`.
- Set `AbrPlayerPolicySpec::default().direct_segment_uris = true` and `RuntimePolicySnapshot::from_config` populating `edge_delivery`.
- Extend `StorageProfileInput`, `StorageProfileSettingsPatch`, `StorageProfileSummary` with `upload_mode`, `edge_delivery`, `signed_url_ttl_secs`.
- Add `validate_edge_delivery_policy`, `validate_media_defaults_with_custom`, and `MetadataStore::set_video_encryption_mode`.
- Test: `cargo test -p stream-core`.

### Task 2: Migrations, Full Policy Persistence & Orphaned Job Retry (`stream-metadata`)
- **Files:** `crates/stream-metadata/migrations/0015_production_hardening_controls.sql`, `crates/stream-metadata/migrations_postgres/0008_production_hardening_controls.sql`, `crates/stream-metadata/src/lib.rs`, `crates/stream-metadata/src/postgres.rs`
- Persist & load `videos.encryption_mode`, `runtime_policies.extras_json` (`retention`, `abr_player`, `security`, `observability`, `edge_delivery`), and `set_video_encryption_mode`.
- Update `validate_admin_job_retry_preconditions` & `retry_admin_job` (SQLite + Postgres) so `pending`/`queued` jobs with `claimed_by IS NULL` can be retried cleanly (`attempts = 0` preserved or incremented safely without corrupting leased running jobs).
- Test: `cargo test -p stream-metadata`.

### Task 3: CloudFront Prefix Signing, Cluster Storage Delivery Config & Worker Key Persistence (`stream-storage`, `stream-worker`)
- **Files:** `crates/stream-storage/src/edge.rs`, `crates/stream-storage/src/cluster.rs`, `crates/stream-storage/src/lib.rs`, `crates/stream-worker/src/orchestrator.rs`
- Add `EdgeUrlSigner::sign_prefix_query` + `CloudFrontSignedUrlSigner::sign_prefix_at` (AWS CloudFront Custom Policy on wildcard URL + bucketed expiry).
- Extend `EdgeUrlSigner` + `NoopEdgeUrlSigner` + `build_edge_url_signer` for `CloudFrontPrefix`.
- Extend `ProfileConfigJson` + `ClusterStorageResolver` to persist/expose `upload_mode`, `edge_delivery`, `signed_url_ttl_secs` + delivery hint lookup (`StorageResolver::profile_delivery_settings`).
- Update `PipelineOrchestrator::commit_ready_metadata` to persist `effective_transcoder.encryption_mode` onto `videos`.
- Test: `cargo test -p stream-storage && cargo test -p stream-worker`.

### Task 4: Zero-Hop Direct Playlists, Per-Video Encryption Key Route, Manifest Export/Apply & Watchdog (`stream-api`, `stream-server`)
- **Files:** `crates/stream-api/src/routes/streams.rs`, `crates/stream-api/src/manifest.rs`, `crates/stream-api/src/routes/manifest.rs`, `crates/stream-api/src/routes/storage.rs`, `crates/stream-api/src/state.rs`, `crates/stream-server/src/lib.rs`
- Fix `get_encryption_key` to check `video.encryption_mode` (with bounded legacy fallback for `None`).
- Implement zero-hop direct signed HLS playlists in `get_stream_artifact` when `direct_segment_uris == true` (extracting relative media/map URIs, preserving `/encryption.key`, signing per unique URI via CDN prefix/file signer or `presign_get_for_edge`, caching raw template in `BoundedManifestCache`, clamping response `Cache-Control`).
- Respect per-profile & live runtime `edge_delivery` / `edge_signing_mode` / `signed_url_ttl_secs` dynamically (using `build_edge_url_signer` on runtime changes).
- Fix `build_effective_redacted_manifest` to export `policy.dispatch`, `policy.abr_player`, `policy.retention`, `policy.security`, `policy.observability`, `policy.edge_delivery`, and profile `upload_mode`/`edge_delivery`.
- Persist all `RuntimePolicy` & `DeploymentManifest` sections (`abr_player`, `retention`, `security`, `observability`, `edge_delivery`), validate media profiles against built-ins + custom TOML profiles, invalidate `manifest_cache` on policy/profile change and `ClusterEvent`.
- Add unclaimed stale-pending job watchdog loop in `stream-server` (`ServerMode::Api` when external dispatch is active).
- Test: `cargo test -p stream-api && cargo test -p stream-server`.

### Task 5: Full-Control Admin UI & CLI Parity (`web/admin/`, `streamctl`)
- **Files:** `web/admin/index.html`, `web/admin/js/views/compute.js`, `web/admin/js/views/storage.js`, `web/admin/js/views/jobs.js`, `crates/streamctl/src/` (if blueprint/status fields benefit).
- Add `1440p` & `2160p` checkboxes; preserve & expose all `dispatch` fields (ECS region/subnets/SG/public IP), `abr_player` (`direct_segment_uris`, `strategy`, buffers), `edge_delivery` (`edge_signing_mode`, `signed_url_ttl_secs`, `cloudfront_prefix_bucket_secs`), `retention`, `security`.
- Expose `upload_mode`, `edge_delivery`, `signed_url_ttl_secs` on Storage Profile editor.
- Show `Retry` button for unclaimed `queued` jobs (`!j.claimed_by`).

### Task 6: Adversarial Bypass Testing, Edge-Case Review & Full Verification
- Write dedicated adversarial / red-team integration tests probing: auth bypass on `/encryption.key`, key-oracle toggle attacks, tenant boundary leakage, SSRF/redirect manipulation, expired/near-expiry signed playlist caching, direct vs strict `307` toggle isolation, invalid profile injection, manifest export round-trip preservation, and concurrent/claimed job retry races.
- Fix any defects uncovered, run full `cargo test --workspace` + JS syntax checks + `git diff` audit.
