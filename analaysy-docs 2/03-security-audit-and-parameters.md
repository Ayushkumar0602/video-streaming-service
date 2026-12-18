# 03 — Security Audit & Parameters Review

Audited across `stream-core`, `stream-http-core`, `stream-api`, `stream-playback-api`, `stream-server`, `stream-media`, and `web/*` at commit `fbd28b7`.

## 1. Critical (P0) Security Findings

### SEC-01 — Worker Control Token vs. Dispatch Webhook Secret Confusion & Per-Job Lease Bypass
- **Locations:** `crates/stream-api/src/routes/internal_workers.rs:254-296, 372-390, 526-554, 1428-1433, 2078-2099, 2934-2942, 3016-3031`
- **Issue:**
  1. `resolve_worker_control_secrets` (`254-296`) accepts **both** `STREAM_WORKER_CONTROL_TOKEN` and `STREAM_DISPATCH_WEBHOOK_SECRET` as equivalent full `ControlSecret` credentials. Compromising an outbound webhook secret grants full worker control-plane access.
  2. `verify_worker_job_or_control` (`372-390`) accepts the cluster-wide `ControlSecret` on all per-job endpoints (`heartbeat`, `presign-uploads`, `presign-downloads`, `progress`, `stage-timing`, `status`, `fanout`, `chunk-complete`, `complete`, `fail`, `release`, `cleanup`). Under `ControlSecret`, `verify_active_lease_ownership` (`526-554`) trusts caller-supplied JSON `worker_id`/`attempt`, allowing any compromised worker to spoof another worker's lease and overwrite another tenant's outputs.
  3. `get_worker_job_status` (`2078-2099`) skips `verify_active_lease_ownership` completely; `cleanup_worker_job` (`2934-2942, 3016-3031`) discards `VerifiedLeaseOwner` and passes untrusted `body.worker_id` to `queue.complete`.
- **Remediation:** Strictly separate `STREAM_DISPATCH_WEBHOOK_SECRET` from `STREAM_WORKER_CONTROL_TOKEN`. Restrict per-job endpoints (`/v1/internal/workers/jobs/{id}/*`) to lease-bound `job_token` only; enforce `verify_active_lease_ownership` on `get_worker_job_status`; always pass `VerifiedLeaseOwner.worker_id` into `queue.complete`.

### SEC-02 — No Replay Protection on `/invoke` HMAC & `SignedExecutionEnvelope`
- **Locations:** `crates/stream-api/src/routes/internal_workers.rs:3088-3238`
- **Issue:** `X-Stream-Signature` / `X-Stream-Timestamp` has no nonce/signature deduplication cache (replayable for 300s, `3128, 3151`). `SignedExecutionEnvelope.job_token` (`3215-3238`) has no `jti`/nonce tracking (replayable for 3600–7200s). Additionally, `build_worker_http_router_with_metrics` (`3097-3099`) only checks `!s.is_empty()` rather than enforcing `MIN_HMAC_SECRET_BYTES` (`32`).
- **Remediation:** Maintain a bounded TTL replay cache keyed by HMAC signature/nonce (300s) and `job_token` `jti` (token TTL); enforce `>= 32` bytes inside `build_worker_http_router_with_metrics`.

### SEC-03 — OIDC `oidc_tenant_claim` Silent Fallback & Named-Field Shadowing
- **Locations:** `crates/stream-http-core/src/auth.rs:140-151, 723-730`
- **Issue:** `OidcJwksAuthPolicy::authorize` resolves tenant via `claims.extra.get(&self.tenant_claim).and_then(|v| v.as_str()).or(claims.tenant_id.as_deref())`. If a custom `oidc_tenant_claim` (e.g., `org_id`) is missing from a token, authorization silently falls back to `claims.tenant_id` instead of failing closed. Because `JwtClaims` declares named fields (`sub`, `tenant_id`, `role`, `roles`, `iss`, `aud`, `exp`, `nbf`) alongside `#[serde(flatten)] extra`, setting `oidc_tenant_claim` to any named field (e.g., `sub`) always yields `None` from `extra`.
- **Remediation:** Resolve named claims explicitly (`"sub"`, `"tenant_id"`, etc.) before checking `extra`, and fail closed (`401`/`403`) whenever the configured `oidc_tenant_claim` is absent.

### SEC-04 — Missing Admin Gate on `GET /v1/storage/profiles`
- **Locations:** `crates/stream-api/src/routes/storage.rs:320-339`
- **Issue:** `list_storage_profiles` does not call `require_admin_access` when `auth.is_enforced()`, allowing any authenticated viewer/uploader token to enumerate global storage profiles whenever the route is reachable.
- **Remediation:** Enforce `require_admin_access` (or scope strictly to tenant-visible metadata without internal endpoint details).

### SEC-05 — Clickjacking on `/admin` via `embed_frame_ancestors`
- **Locations:** `crates/stream-http-core/src/common.rs:565-594, 645-647`
- **Issue:** Configuring third-party video embed origins injects `embed_frame_ancestors` into `Content-Security-Policy: frame-ancestors` on `/admin` routes too. In modern browsers, CSP `frame-ancestors` supersedes `X-Frame-Options: SAMEORIGIN`, allowing embed partners to frame the Admin UI.
- **Remediation:** Force `frame-ancestors 'none'` (or `'self'`) unconditionally for `/admin` and `/v1/admin` paths regardless of `embed_frame_ancestors`.

### SEC-06 — Static Per-Video AES-128-CBC IV Reuse & Non-Rotatable Key Derivation
- **Locations:** `crates/stream-core/src/crypto.rs:169-230`
- **Issue:**
  1. `derive_iv` (`201-209`) returns a single deterministic IV per `video_id` for all segments, violating IND-CPA across segments with identical fMP4/MPEG-TS headers or static frames.
  2. `key_id` (`format!("k-{video_id}")`, `226`) has no master key version (`kid`)—rotating `STREAM_MASTER_KEY` permanently breaks playback of all existing encrypted VOD assets.
  3. Key derivation omits `tenant_id` and uses raw HMAC truncation instead of RFC 5869 HKDF-SHA256.
  4. `StaticAes128KeyProvider::new` (`169-187`) auto-decodes arbitrary UTF-8 byte slices as hex/base64, risking silent mis-keying if raw ASCII bytes are passed.
- **Remediation:** Omit static `IV=` in `#EXT-X-KEY` (using RFC 8216 §5.2 media-sequence IVs) or derive per-segment IVs; introduce versioned `kid` (`v1:k-{video_id}`) with a multi-key ring for rotation; migrate to HKDF-SHA256 bound to `(kid, tenant_id, video_id)`.

### SEC-07 — Missing Memory, Disk, CPU & Process Caps on FFmpeg/FFprobe Subprocesses
- **Locations:** `crates/stream-media/src/process.rs:338-344, 388-395, 456-478, 545-551`
- **Issue:** `pre_exec` sets only `RLIMIT_CORE = 0` and `RLIMIT_NOFILE = 1024`. Crafted media decompression bombs can OOM-kill the worker host or fill ephemeral disk long before the 7,200s wall-clock timeout. Furthermore, `pg_handle.disarm()` (`391`) runs *before* `stdout_task`/`stderr_task` drain, letting grandchildren survive, and `ProcessGroupGuard::drop` (`545-551`) sends `SIGKILL` without reaping.
- **Remediation:** Set `RLIMIT_AS` (or cgroup v2 memory limits), `RLIMIT_FSIZE`, `RLIMIT_CPU`, and `RLIMIT_NPROC` in `pre_exec`; move `pg_handle.disarm()` after pipe tasks finish; ensure child reaping on drop.

### SEC-08 — Proxy Header Parsing (`X-Forwarded-For`, `Forwarded`, `X-Forwarded-Proto`, `X-Forwarded-Host`)
- **Locations:** `crates/stream-http-core/src/common.rs:463-511`, `crates/stream-http-core/src/rate_limit.rs:237-253, 272-278`, `crates/stream-api/src/routes/internal_workers.rs:675-689`
- **Issue:**
  1. `extract_client_ip_from_parts` (`rate_limit.rs:237-253`) walks leftward past unparseable rightmost XFF tokens (e.g., `ip:port` or `unknown`) into client-spoofable entries, ignores RFC 7239 `Forwarded: for=...`, and collapses missing `ConnectInfo` into a single `"unknown"` bucket (shared DoS).
  2. `extract_forwarded_proto` (`common.rs:463-511`) prioritizes `X-Forwarded-Proto` over RFC 7239 `Forwarded` and walks left past malformed rightmost hops.
  3. `resolve_control_plane_base_url` (`internal_workers.rs:675-689`) trusts the **leftmost** `X-Forwarded-Host` entry for worker callback URLs.
- **Remediation:** Fail closed at the first unparseable rightmost hop; prefer RFC 7239 `Forwarded`; require explicit `STREAM_CONTROL_PLANE_URL` rather than deriving callback hosts from `X-Forwarded-Host`.

## 2. High-Severity (P1) Security Findings

### SEC-09 — Hardened-Mode Configuration Validation Bypasses (`stream-core/src/config.rs`)
- `allow_public_streams` defaults to `true` (`1107-1109`) and is never rejected under `hardened = true`.
- Plaintext `http://` is permitted in hardened mode for `storage.s3_endpoint` (`1505`), `storage.public_base_url` (`1513`), `webhooks.url` (`1655`), `observability.otlp_endpoint` (`1801`, also skips SSRF checks), and `queue.bridge_*_url` (`2095-2115`, even with `bridge_auth_token`).
- SQLite is allowed under `hardened = true` (`2332-2362`).
- `metrics_enabled = true` with `metrics_auth_token = None`, `enable_hsts = false`, wildcard `admin_listen_addr = 0.0.0.0:9090`, and `streams_rate_limit_rps = 0` are not rejected under `hardened = true`.
- `auth.api_keys[i].key` (`1676-1681`), `metrics_auth_token` (`1793-1799`), `bridge_auth_token` (`2116-2122`), and `kms.vault_token` (`2189-2195`) accept 1-character secrets; `webhooks.secret` (`772`) accepts `Some("")`; `admin_bootstrap_token` (`1875`) accepts 16 bytes (below `MIN_HMAC_SECRET_BYTES = 32`).
- `auth.oidc_jwks_uri` (`1738-1742`) reuses `webhooks.allow_private_urls` as its SSRF override.

### SEC-10 — Secret Redaction & Log Scrubbing Gaps
- **`redact_db_url` (`config.rs:555-563`)**: Uses `split_once('@')` instead of authority-bounded `rsplit_once('@')`, leaking passwords containing `@` (e.g., `user:p@ss@host` → `[redacted]@ss@host`) and leaving `?password=` / `?sslpassword=` unredacted.
- **Unredacted `Debug` URLs**: `StorageConfig`, `WebhookConfig`, `QueueConfig`, `KmsConfig`, `ObservabilityConfig`, and `AuthConfig` print raw URLs without `redact_url_userinfo`. `ApiKeyRecord` (`domain.rs:1536-1542`) derives `Debug` including `key_hash_hex`.
- **Unscrubbed stdout & `RingLogLayer` gaps (`diagnostics.rs:103-248`, `telemetry.rs:68-74`)**: Only `RingLogLayer` scrubs logs; the primary `fmt::layer()` writes unscrubbed logs to stdout/stderr. `RingLogLayer` misses `x-playback-token:`, `x-stream-signature:`, CloudFront `Policy=`, JSON-quoted secrets (`"token":"..."`), raw JWTs (`eyJ...`), and Rust `Debug`-formatted `HeaderMap` quotes (`"x-api-key": "..."`).

### SEC-11 — Media Path, Argument Injection & Key Staging Hardening
- **`VAAPI_DEVICE` unvalidated (`stream-media/src/hw.rs:40-46, 117, 279`)**: Passed raw to `ffmpeg -vaapi_device` with no `/dev/dri/` prefix or leading-`-` check.
- **`output_dir` unvalidated (`packager.rs:630-722, 1090-1108`, `transcoder.rs:1464-1477`)**: Not checked for leading `-`, newlines, or FFmpeg URI schemes.
- **Leaf-only symlink checks & TOCTOU (`process.rs:137-204`)**: Checks only leaf `symlink_metadata`, ignores `NotFound` (`162`), and passes path strings instead of `O_NOFOLLOW` FDs.
- **AES-128 key staging (`packager.rs:734-868`)**: Falls back to `/tmp` (`790-797`), leaves `key_bytes` unzeroized, uses `truncate(true)` + path-based `set_permissions` instead of `O_NOFOLLOW` + `fchmod`.

### SEC-12 — Rate Limiting, Playback Cookies & API Key Edge Cases
- **Pre-auth CPU burn (`stream-api/src/rate_limit.rs:27-64`)**: Checks `is_exhausted(&ip_key)` without deducting a token before calling `state.auth.authorize(...)` (RS256/JWKS CPU burn).
- **Unthrottled endpoints**: `/healthz` (hardened auth), `/healthz/ready` (DB query), `/metrics` (global lock), `/v1/videos/{id}/abr-config` (auth + 2 DB queries), and `/watch/{id}` bypass rate limiters (`stream-api/src/routes/mod.rs:109-122`, `stream-playback-api/src/routes.rs:2060-2068`).
- **`ttl_days: Some(0)` creates never-expiring API keys (`auth_admin.rs:463-474`)**.
- **Spoofable `Host` strips `; Secure` from playback cookies (`videos.rs:385-392, 420-442`)**; `GET /v1/videos` mints up to 200 playback tokens without `Cache-Control: no-store` (`videos.rs:123-127, 224-253`); `/v1/internal/workers/*` embeds `?token={job_token}` in fallback source/object URLs (`internal_workers.rs:392-411, 1089-1092`).
- **`/metrics` exposed on public `:8080` whenever `metrics_auth_token` is set (`common.rs:830-837`)**, even when `:9090` is active.
- **Internal `s3_endpoint` leaked in public CSP (`common.rs:624-629, 646`)**; CSP omits `base-uri 'self'` and `form-action 'self'`.
- **`--control-token` CLI argv exposure (`stream-worker.rs:51-53`)** leaks secrets in `/proc/<pid>/cmdline`.

### SEC-13 — Web & Admin UI Security (`web/*`)
- **Admin token persisted in `sessionStorage` (`web/admin/js/api.js:1, 96-129`, `main.js:228, 380-385`)**: Plaintext admin bearer token stored in `sessionStorage` under `stream_admin_console_session_v2`.
- **Arbitrary `apiBase` credential exfiltration (`web/admin/js/api.js:17-32, 137-157`, `web/app.js:92-104, 180-186`)**: Both UIs accept any `http://` or `https://` `apiBase` and immediately transmit `Authorization: Bearer` / `X-Admin-Token` to that origin (including cleartext `http://`).
- **Playback token leakage in URLs (`web/app.js:797, 861-878, 3485-3508`)**: Appends `?token=` across manifests, posters, sprites, and WebVTT instead of preferring `HttpOnly` playback session cookies.
- **Verified Strength:** Zero unescaped `innerHTML` sinks across `web/app.js` and all `web/admin/js/views/*.js` modules.

## 3. Zeroization & Cryptographic Hygiene Summary (`P2`)

- **Unzeroized key/secret buffers:** `resolve_aes128_derivation_secret`, `derive_raw_key`, `derive_iv`, `MediaEncryptionKey`, `EncryptionSpec`, `WorkerEncryptionSpec`, `AuthPolicySecrets`, `RuntimeR2Config`, `StorageProfileInput`, and `stream-worker/src/dispatch/aws_creds.rs:23-43` (missing `Zeroize` + `Drop` unlike `stream-storage/src/aws_creds.rs:33-40`).
- **HS256 untrimmed signing key (`auth.rs:184-196`)**: Validates trimmed length but signs with untrimmed bytes.
- **Silent drop of `PlaybackTokenSigner` (`auth.rs:1328-1332`)**: `.ok()` silently disables signing on short secret instead of failing startup.
- **Unbounded `revoked_key_ids` (`auth.rs:1034-1038`)** and missing `subject` on static API keys (`auth.rs:1211-1219`).
- **Storage key character hygiene (`keys.rs:157-236`)**: Allow `%`, `:`, leading dots, and unbounded lengths in `validate_id`/`validate_ext`/`validate_relative_path`; add tenant prefixing (`tenants/{tenant_id}/videos/{video_id}/...`) for IAM-level isolation.
