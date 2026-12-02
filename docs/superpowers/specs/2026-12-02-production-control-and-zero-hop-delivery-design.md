# Production Control, Reliability & Zero-Hop Delivery Design

> **Date:** 2026-12-02
> **Scope:** Cross-crate architectural fixes (`stream-core`, `stream-metadata`, `stream-storage`, `stream-worker`, `stream-api`, `streamctl`, `web/admin`) resolving bugs and bottlenecks identified during AWS & Azure cloud testing while giving developers full declarative & UI control with **security, performance, and cost efficiency** prioritized.

---

## 1. Goals & Non-Goals

### Goals
1. **Correctness & Reliability (Zero Silent Breakage)**
   - Persist `encryption_mode` per video on packaging completion so global `RuntimePolicy` switches (`aes128` ↔ `none`) never break playback of existing videos (`keyLoadError HTTP 404`), while strictly preserving tenant/RBAC/auth gates on `/streams/{id}/encryption.key`.
   - Preserve active `dispatch` configuration across `GET /v1/admin/manifest/export`, `DeploymentManifest` round-trips, and Admin UI saves (`Compute & Policy`).
   - Persist and hot-reload **all** `RuntimePolicySnapshot` fields (`media`, `auth`, `dispatch`, `retention`, `abr_player`, `security`, `observability`) plus runtime `edge_delivery` / `signed_url_ttl_secs` controls across both SQLite and PostgreSQL clusters.
   - Allow safe recovery of orphaned unclaimed `pending`/`queued` transcode jobs without forcing `cancel` → `retry`, plus optional automatic watchdog re-dispatch in `api` mode.
   - Add native `1440p` and `2160p` (4K) profiles to `built_in_profiles()` + Admin UI, and validate media profiles upfront on `RuntimePolicy` / `DeploymentManifest` apply.
2. **Performance & Cost Efficiency (Zero-Hop Delivery)**
   - Eliminate per-chunk Control Plane `307` round-trips (`65–520ms` overhead + uncacheable origin traffic) whenever `abr_player.direct_segment_uris = true` by embedding short-lived signed segment/media URIs directly inside HLS media playlists (`v_*/playlist.m3u8`, `a_*/playlist.m3u8`).
   - Add **prefix-scoped CloudFront Custom Policy signing** (`/videos/<id>/cmaf/*`) with deterministic expiry bucketing so CDN edge POPs cache byte ranges across requests without losing URL access control.
   - Ensure in-memory manifest caching never serves near-expiry or expired signed segment URLs and invalidates immediately when `RuntimePolicy` or `StorageProfile` changes.
   - Keep `direct_segment_uris: false` as an instant strict-revocation switch (per-chunk Control Plane `307` enforcement).
3. **Full Developer Control (`StorageProfile`, `RuntimePolicy`, `DispatchPolicy`, Admin UI)**
   - Persist `upload_mode`, `edge_delivery`, `public_base_url`, and `signed_url_ttl_secs` on `StorageProfile` cleanly across `streamctl`, manifests, and Admin UI.
   - Preserve all ECS/Kubernetes/webhook fields in `web/admin/js/views/compute.js` and expose controls for `1440p`/`2160p`, `direct_segment_uris`, `signed_url_ttl_secs`, `edge_signing_mode`, `abr_player`, `retention`, `security` (HSTS / CSP / frame-ancestors), and `observability`.

### Non-Goals & Anti-Goals
- Do **not** silently expose raw S3/Blob buckets publicly (`ContainerPublicAccess` / public ACLs remain forbidden).
- Do **not** proxy `#EXT-X-KEY` through object storage/CDN; `/streams/{id}/encryption.key` must always remain gated on the Control Plane with `Cache-Control: private, no-store`.
- Do **not** allow SSRF bypasses, tenant cross-reads, expired/tampered edge signatures, or plaintext credential leaks in redacted exports or responses.

---

## 2. Approaches Considered

| Approach | Summary | Trade-offs | Decision |
| :--- | :--- | :--- | :--- |
| **Approach 1: Unified Declarative Core + Full Control** | Additive SQLite/Postgres migrations (`encryption_mode` on `videos`, `extras_json` on `runtime_policies`), per-profile edge/CDN persistence, zero-hop direct signed playlists + prefix CDN signing, full `export_manifest` & UI parity. | Touches schema + API + Storage + Metadata + UI, but leaves zero static/TOML-only traps and cleanly separates per-video vs global state. | **Selected** |
| **Approach 2: Targeted Control-Plane Patch** | Patch `export_manifest`, UI JSON merge, retry preconditions, and `2160p` without DB schema changes; infer encryption mode dynamically from storage probes. | Smaller diff, but drops `abr_player`/`retention`/`security`/edge TTL across restarts and forces TOML edits + server restarts for delivery tuning. | Rejected |

---

## 3. Architecture & Component Design

### 3.1 Additive Database Schema (`0015` SQLite / `0008` Postgres)
- **`videos` table:** `ALTER TABLE videos ADD COLUMN encryption_mode TEXT;`
  - Nullable for legacy rows. Populated by worker (`set_video_encryption_mode`) right before transitioning video to `Ready`.
  - `VideoAsset` adds `#[serde(default)] pub encryption_mode: Option<String>`.
- **`runtime_policies` table:** `ALTER TABLE runtime_policies ADD COLUMN extras_json TEXT NOT NULL DEFAULT '{}';`
  - Stores `{ retention, abr_player, security, observability, edge_delivery }`. Backward-compatible with existing rows (`'{}'` deserializes to defaults).
- **`storage_profiles.config_json`:** Backwards-compatible JSON additions inside `ProfileConfigJson`:
  - `upload_mode: Option<String>`, `edge_delivery: Option<String>`, `signed_url_ttl_secs: Option<u64>`.

### 3.2 Per-Video Encryption Key Resolution (`get_encryption_key`)
- **Strict Precedence Order:**
  1. Authorize stream caller (`authorize_stream_access`) & verify ready/tenant scope (`ensure_video_ready`).
  2. Inspect `video.encryption_mode`:
     - `Some(mode)` if `is_aes128_encryption_mode(mode)` → derive & return 16-byte key (`private, no-store`).
     - `Some(mode)` if `!is_aes128_encryption_mode(mode)` (e.g. `"none"`, `"cenc_clear_key"`) → return `404 Not Found` immediately (cannot be bypassed by toggling global policy).
     - `None` (legacy pre-migration row or API-test fixture) → check global `runtime_policy.media.encryption_mode` / `config.transcoder.encryption_mode`; if still `"none"`, perform a bounded fallback check on the video's first HLS rendition playlist on storage for `#EXT-X-KEY:METHOD=AES-128` (serving only if the playlist genuinely declares AES-128).
  3. Derive key via `StaticAes128KeyProvider` using `STREAM_MASTER_KEY`.

### 3.3 Built-In Profiles & Upfront Media Policy Validation
- Add `1440p` (`2560x1440`, crf `20`, maxrate `9000` kbps, bufsize `18000` kbps, audio `192` kbps, H.264) and `2160p` (`3840x2160`, crf `19`, maxrate `18000` kbps, bufsize `36000` kbps, audio `192` kbps, H.264) to `built_in_profiles()`.
- Validate every profile name in `validate_media_defaults_with_config` (checking `built_in_profiles()` + `config.transcoder.custom_profiles` if available, and rejecting unknown names in `validate_media_defaults` if not in built-ins when custom profiles aren't configured) **before** persisting `RuntimePolicy` or `DeploymentManifest`. Deduplicate and reject empty profile lists.

### 3.4 Zero-Hop Direct Signed Playlists & Prefix CDN Signing
- **Developer Policy Knobs:**
  - `abr_player.direct_segment_uris` (configurable `bool`, exposed cleanly in `RuntimePolicy`, `DeploymentManifest`, `abr-config`, and Admin UI — default `true` in `AbrPlayerPolicySpec::default()` for zero-hop performance unless the developer/test sets `false` — note verified existing tests do not assert `direct_segment_uris == false`).
  - `RuntimePolicy.edge_delivery` (`EdgeDeliveryPolicySpec` / `RuntimePolicySnapshot`):
    - `signed_url_ttl_secs: u64` (bounds `30..=3600`, default derived from `config.storage.signed_url_ttl_secs`).
    - `edge_signing_mode: Option<String>` (`auto | presigned_get | cloudflare_hmac | cloudfront_signed_url | cloudfront_prefix | none`).
    - `cloudfront_prefix_bucket_secs: u64` (default `60`, bounds `0..=600`) for deterministic expiry bucketing when prefix signing is active.
  - **`StorageProfile` Per-Profile Override:** `public_base_url`, `edge_delivery` (`auto | presigned | public_url | proxy`), `upload_mode`, `signed_url_ttl_secs`.
- **CloudFront Custom Policy Prefix Signing (`edge.rs`):**
  - Extend `CloudFrontSignedUrlSigner` with `sign_prefix_at(resource_wildcard_url, expires_at_unix)` generating standard AWS CloudFront Custom Policy:
    `Policy=<url_safe_b64>&Signature=<url_safe_b64>&Key-Pair-Id=<id>` on `https://<cdn>/videos/<id>/cmaf/*`.
  - When `cloudfront_prefix_bucket_secs > 0`, quantize `exp = ((now / bucket) + 1) * bucket + ttl` so every client fetching `.m3u8` during the same time bucket gets the exact same `Policy` + `Signature` (enabling CDN edge POP cache hits!).
- **Playlist Rewriting & Signing (`streams.rs` & `manifest.rs`):**
  - When rendering `master.m3u8`:
    - If `edge_delivery` is `proxy` → keep relative `v_*/playlist.m3u8` (served by Control Plane so Control Plane can rewrite segment playlists per-caller/TTL cleanly!).
    - Never bypass Control Plane auth on `master.m3u8` or `v_*/playlist.m3u8` unless an explicit unauthenticated CDN `public_url` mode is chosen.
  - When rendering `v_*/playlist.m3u8` / `a_*/playlist.m3u8` and **`direct_segment_uris == true`** and `edge_delivery != proxy`:
    1. Keep the raw S3/Blob playlist cached in `BoundedManifestCache` (singleflight, zero redundant storage reads).
    2. Extract unique relative media URIs (`media.mp4`, `media.ts`, `init.mp4`, etc. — **never** touching `/streams/{id}/encryption.key` or external `http(s)://` URLs!).
    3. Sign each unique URI according to the profile's effective delivery mode:
       - If profile has `public_base_url` + active `EdgeUrlSigner` (`CloudFrontSignedUrl` / `CloudflareHmac` / `CloudFrontPrefix`): sign CDN URL (`public_base_url/videos/<id>/cmaf/<rel_path>`). For `CloudFrontPrefix`, compute one prefix policy on `public_base_url/videos/<id>/cmaf/*` and append those exact `Policy/Signature/Key-Pair-Id` query params cleanly to each segment URL!
       - Else if profile has `public_base_url` and `edge_delivery == public_url` (or `edge_signing_mode == none`): rewrite directly to `public_base_url/...`.
       - Else (`presigned_get` or `Auto` fallback): call `storage.presign_get_for_edge(key, effective_ttl)` once per unique file URI!
    4. Replace matching relative URIs (`#EXT-X-MAP:URI="..."` and segment URI lines) in the playlist, **explicitly preserving `#EXT-X-KEY:URI="/streams/{id}/encryption.key"`** pointing to Control Plane.
    5. Clamp playlist HTTP `Cache-Control` `max-age` to `min(60, effective_ttl / 4).max(1)` (`private, max-age=...` when signed so shared caches do not distribute near-expiry credentials across users; `manifest_cache` only stores raw template bytes, never stale signed strings!).
  - When **`direct_segment_uris == false`** (strict per-chunk mode):
    - Leave segment URIs relative to the Control Plane (`/streams/{id}/...`), enforcing auth + `307` redirect (or proxy if `edge_delivery == proxy`) on every single chunk.
  - For **`manifest.mpd`** (`DASH`):
    - RFC 3986 relative `<BaseURL>` resolution drops query parameters on `<BaseURL>`, so when per-URL query signing is active without cookies, keep `<BaseURL>` pointed at Control Plane `redirect_segments_to_public_url` (`307`), and use direct `<BaseURL>` when `edge_delivery == public_url` or unsigned CDN is active.

### 3.5 Manifest Export Fidelity, Dispatch Recovery & Admin UI
- **`export_manifest` (`manifest.rs`):** Read `policy = load_effective_runtime_policy(&state)` and populate `spec.compute = policy.dispatch.redacted()`, `spec.abr_player`, `spec.retention`, `spec.security`, `spec.observability`, `spec.media_defaults = policy.media`, `spec.auth_idp = policy.auth`, and preserve `storage_profiles[].upload_mode` / `edge_delivery`.
- **`RuntimePolicy` & `ClusterControlBus` Synchronization:**
  - Persist `extras_json` alongside `media_json`, `auth_json`, `dispatch_json`.
  - Clear `state.manifest_cache` whenever `RuntimePolicy` or `StorageProfile` updates locally or via `ClusterEvent::RuntimePolicyChanged` / `StorageProfilesChanged`.
- **Job Recovery & Unclaimed Watchdog (`metadata`, `admin_ops.rs`, `server`):**
  - Update `validate_admin_job_retry_preconditions`: permit retry from `dead | failed | cancelled`, **AND** from `pending | queued` when `claimed_by.is_none()` (orphaned un-dispatched job). Reset `updated_at = now` and re-fire `state.dispatch_bridge.notify_job_enqueued(...)`.
  - Add a lightweight background re-dispatcher task when running in `--mode api` with `worker_executor != "embedded"`: periodically scan unclaimed `pending` jobs older than `stale_unclaimed_dispatch_secs` (default `30s`) bounded to a batch and re-trigger `notify_job_enqueued` so transient webhook/ECS failures self-heal without manual intervention (guarded by an in-memory cooldown map per `job_id` so it never spam-launches duplicate tasks!).
- **Admin UI (`web/admin/`):**
  - Add `1440p` and `2160p` chips in `web/admin/index.html` + `compute.js`.
  - Merge `dispatchSpec` onto existing `ctx.state.runtimePolicy.dispatch` and expose inputs for `ecs_region`, `ecs_launch_type`, `ecs_subnets`, `ecs_security_groups`, `ecs_assign_public_ip`, `abr_player` (`strategy`, `direct_segment_uris`, `default_bandwidth_bps`, `min_buffer_secs`, `max_buffer_secs`), `signed_url_ttl_secs`, `edge_signing_mode`, `retention`, and `security` headers/origins.
  - Expose `edge_delivery`, `upload_mode`, and `signed_url_ttl_secs` in `web/admin/js/views/storage.js`.
  - Enable `Retry` button on `jobs.js` for unclaimed `queued`/`pending` jobs (`!j.claimed_by`).

---

## 4. Security & Bypass Verification Plan
- **Encryption key bypass tests:**
  - Attempt `GET /encryption.key` without auth when `AuthMode::ApiKey`/`Jwt` is active → `401/403`.
  - Attempt cross-tenant `GET /encryption.key` → `403/404`.
  - Encode Video A under `aes128`, switch global policy to `none`, encode Video B under `none`:
    - Video A `/encryption.key` → `200 OK` (exact derived key).
    - Video B `/encryption.key` → `404 Not Found` (cannot trigger key oracle for unencrypted video even by switching global policy!).
- **Direct playlist bypass & expiry tests:**
  - Toggle `direct_segment_uris: false` vs `true`: verify `false` never leaks signed storage URLs in `.m3u8` and enforces `307` token check; verify `true` never caches stale signed URLs past freshness window and never rewrites `#EXT-X-KEY` onto public storage.
  - Inject tampered URLs / invalid `signed_url_ttl_secs` (`0`, `999999`) / SSRF endpoints (`http://169.254.169.254/...`) → rejected `400/422`.
- **Dispatch & Manifest Integrity tests:**
  - Export manifest after configuring `ecs_task` → assert exported YAML retains `worker_executor: ecs_task`, `ecs_cluster`, `ecs_subnets`, `webhook_url`, etc.; re-applying exported manifest with `2160p` preserves `ecs_task` cleanly.
  - Apply `RuntimePolicy` with invalid profile `"9999p"` → rejected with `400 Validation`, previous policy intact.
  - Apply `DeploymentManifest` rollback / batch apply → verify `abr_player`, `security`, `retention`, `signed_url_ttl_secs`, `edge_delivery` persist across simulated restart (reloading from DB!).
- **Orphaned Job Recovery tests:**
  - Create job in `pending` with `claimed_by = None`, retry via `POST /v1/admin/jobs/{id}/retry` → `200 OK`, dispatch fires; attempt retrying an actively `running`/`leased` job with `claimed_by = Some(...)` → `409 Conflict`.
