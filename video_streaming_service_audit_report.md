# Production Security, Performance & Benchmark Audit Report

**Repository:** `https://github.com/Ayushkumar0602/video-streaming-service`  
**Audited Commit:** `9a912ec` (`fix(media): use platform-specific UnixRlimitResource on Linux glibc and fail fast in buildspec [skip ci]`)  
**Audit Date:** 2026-12-18  
**Overall Verdict:** **CONDITIONAL GO** (0 P0 blockers, 5 P1 items, 5 P2 edge cases)

## Executive Summary

The `video-streaming-service` 3-plane Rust architecture (`control-plane`, `playback`, `worker`, plus `streamctl` CLI and Admin/Studio web interfaces) demonstrates strong defensive engineering across SSRF protection, FFmpeg/ffprobe sandboxing, constant-time authentication, bounded LRU/singleflight manifest caching, and container hardening. All runnable automated checks in the audit environment passed cleanly (`10/10` Web ABR & multipart upload tests, `8/8` Admin UI security/telemetry checks, and `verify_docs_parity.py`).

Production sign-off is **conditional** on resolving **5 P1 findings** before general rollout:
1. A worker container OOMKill (`Exit 137`) defect in `docker-compose.production.yml` caused by mounting `/data/tmp` as a `4g` RAM-backed `tmpfs` inside a `4g` `mem_limit`.
2. Playback token leakage and CDN cache-busting on DASH MPD `<SegmentTemplate>` URIs when CloudFront prefix signing or CDN `BaseURL` rewriting is active.
3. Missing `EdgeSigningMode::Auto` TTL clamping in `redirect_cache_policy_with_ttl`, which can serve cached redirects past CloudFront prefix bucket rollovers.
4. Two unretried PostgreSQL AB-BA lock-ordering paths in distributed chunk fan-out and deletion job completion.
5. An Admin UI login regression in `web/admin/js/main.js` that swallows `/v1/admin/overview` 403/500 errors and drops initial dashboard telemetry.

*Scope Note:* `rustc`/`cargo` were unavailable in the isolated audit sandbox, so Rust crates were audited via static code and schema review, while FFmpeg/CMAF transcode benchmarks and JS/Python verification suites were executed live on a 2-vCPU Linux host (`Intel Xeon 6985P-C`, 7.76 GiB RAM).

## Verification & Automated Checks Summary

| Check / Suite | Command | Outcome | Notes |
| :--- | :--- | :--- | :--- |
| Web ABR & Upload Manager Tests | `node --test web/abr-engine.test.mjs web/upload-manager.test.mjs` | **PASS (10/10)** | Verified 307 TTFB filtering, multipart resumption, ETag checks, 403 re-sign |
| Admin UI Security & Module Checks | `node scripts/check_admin_ui.mjs` | **PASS (8/8)** | Verified zero `localStorage` secret persistence, XSS escaping, worker badges |
| Docs & Route Parity | `python3 scripts/verify_docs_parity.py` | **PASS** | Verified Axum routes, Plan 3–5 features, status banners, and markdown links |
| Local Transcode Benchmarks | `scripts/benchmark_transcode.py --mode local` | **PASS (4 runs)** | Single-pass & distributed chunking on sample MP4 + synthetic 1080p clip |
| Rust Integration & Live API Load Tests | `cargo test` / `--mode api` | **NOT RUN** | Requires Rust toolchain & running PostgreSQL + Control/Playback planes |

## Findings Summary Matrix

| ID | Severity | Domain | Location | Summary |
| :--- | :--- | :--- | :--- | :--- |
| **PERF-01** | **P1** | Stability / Infra | `docker-compose.production.yml:179-183` | `worker` mounts `/data/tmp` as `4g` RAM-backed `tmpfs` inside `mem_limit: 4g` (OOMKill risk) |
| **SEC-01** | **P1** | Security / CDN | `crates/stream-playback-api/src/routes.rs:243-247` | `get_manifest_mpd` appends API `token` to CDN-routed `<SegmentTemplate>` URIs |
| **PERF-02** | **P1** | Caching / CDN | `crates/stream-playback-api/src/routes.rs:1102-1110` | `redirect_cache_policy_with_ttl` omits `EdgeSigningMode::Auto` from prefix TTL clamping |
| **PERF-03** | **P1** | Database / Locks | `crates/stream-queue/src/postgres.rs:730-842`, `crates/stream-metadata/src/postgres.rs:2356-2439` | Unretried Postgres AB-BA lock order (`jobs -> videos` FK and `deletion_jobs -> videos`) |
| **SEC-02** | **P1** | Auth / Admin UI | `web/admin/js/main.js:145, 222-225` | `refreshCoreTelemetry()` exits early on `!state.authenticated`, swallowing login errors |
| **SEC-03** | **P2** | Secret Redaction | `crates/stream-server/src/diagnostics.rs:192-208` | Non-Bearer/Basic `Authorization:` schemes & tab-separated headers leak credentials |
| **SEC-04** | **P2** | Auditability | `crates/stream-http-core/src/auth.rs:108-112` | Static global API keys return `subject: None` (`actor_subject = NULL` in audit logs) |
| **SEC-05** | **P2** | Path Safety | `crates/stream-media/src/splitter.rs:273-280` | Leaf-only `symlink_metadata` check misses intermediate directory symlinks in local concat |
| **SEC-06** | **P2** | Deployment | `crates/streamctl/src/blueprints.rs:685-705` | `ec2-compose` enables hardened mode without `STREAM_SERVER__RATE_LIMIT_RPS` or `stream.toml` |
| **PERF-04** | **P2** | Worker Resilience | `examples/custom-python-worker/worker.py:152-159` | `download_source` loop ignores `cancel_ev` and `_SHUTDOWN_REQUESTED` |

## Security Audit

### Verified Baseline Controls
- **Connect-Time SSRF & IMDS Protection (`crates/stream-storage/src/ssrf.rs`)**: `ValidatedPublicDnsResolver` validates resolved socket addresses immediately prior to TCP connect, defeating DNS rebinding TOCTOU attacks. HTTP redirects and proxies are disabled (`redirect::Policy::none()`, `no_proxy()`), and cloud metadata endpoints (`169.254.169.254`, `fd00:ec2::254`, `::ffff:169.254.169.254`, `100.100.100.200`, `metadata.google.internal`) are unconditionally blocked even when `allow_private_endpoints = true`.
- **FFmpeg & ffprobe Sandboxing (`crates/stream-media/src/process.rs`)**: Enforces `-protocol_whitelist file,pipe`, restricts user media demuxers via `USER_MEDIA_FORMAT_WHITELIST` (excluding `hls`, `dash`, `concat`, `rtp`, `rtsp`, `sdp`, `tty`, `image2`), bounds `-probesize` (`10 MB`) and `-analyzeduration` (`10s`), applies OS `rlimit` caps and process-group `killpg` cleanup, and rejects `-` flag-prefixed paths, control characters, and URI/FFmpeg pseudo-protocol schemes.
- **Cryptography & Authentication (`crates/stream-core/src/config.rs`, `crypto.rs`, `crates/stream-http-core/src/auth.rs`)**: Enforces `MIN_HMAC_SECRET_BYTES = 32` for HS256, playback signing, edge HMAC, and AES-128 key derivation secrets; uses constant-time SHA-256 digest comparison (`ct_eq`) for API keys; enforces hardened startup invariants (`security.hardened = true`).
- **Container & Transport Hardening (`Dockerfile`, `docker-compose.production.yml`)**: Digest-pinned base images (`rust:1-bookworm`, `debian:bookworm-slim`, `google/shaka-packager:v3.9.3`, `postgres:16-alpine`), non-root `USER 10001:10001`, `read_only: true`, `cap_drop: [ALL]`, `no-new-privileges:true`, `pids_limit`, PostgreSQL TLS (`ssl=on` + `?sslmode=require`), and loopback-only admin binding (`127.0.0.1:9090`).

### Open Security Findings & Remediations

#### SEC-01 (P1): API Playback Token Leaked to CDN & Cache-Busted in DASH MPD
- **Location:** `crates/stream-playback-api/src/routes.rs:243-247`
- **Root Cause:** In `get_manifest_mpd`, `apply_query_token_post_cache(template, &stream_auth, propagate_playback_token_to_mpd)` executes unconditionally even when `post_cache_base.is_some()` (CloudFront prefix signing or public CDN `BaseURL` rewrite).
- **Impact:** Appends `&amp;token=<playback_token>` to CDN-routed `<SegmentTemplate>` URIs, leaking API-scoped playback tokens into third-party CDN logs and busting shared CDN segment caches across viewers.
- **Remediation:** Only propagate the API query token when segments are served through the Playback Plane (`post_cache_base.is_none()`):
  ```rust
  let final_cached = if post_cache_base.is_none() {
      apply_query_token_post_cache(template, &stream_auth, propagate_playback_token_to_mpd)
  } else {
      template
  };
  ```

#### SEC-02 (P1): Admin UI Sign-In Swallows `/v1/admin/overview` Auth Errors
- **Location:** `web/admin/js/main.js:145, 222-225`
- **Root Cause:** `signIn()` calls `await refreshCoreTelemetry()` on line 223 *before* setting `state.authenticated = true` on line 225. Inside `refreshCoreTelemetry()`, line 145 executes `if (reqSeq !== state.refreshSeq || !state.authenticated) return false;` before line 146 checks `if (overview.status !== 'fulfilled') throw overview.reason;`.
- **Impact:** A `403 Forbidden` or `500` response from `/v1/admin/overview` during login is silently ignored; the UI transitions into the dashboard with empty initial telemetry until the next poll interval.
- **Remediation:** Pass an explicit `allowUnauthenticated = false` parameter from `signIn()` (or check `overview.status !== 'fulfilled'` before the `!state.authenticated` guard when triggered by `signIn()`).

#### SEC-03 (P2): Incomplete `Authorization:` Header Redaction in Diagnostics
- **Location:** `crates/stream-server/src/diagnostics.rs:192-208`
- **Root Cause:** `redact_marker_values_ci` only skips ASCII space (`b' '`, omitting `\t`) after `:` and terminates redaction at the first whitespace for markers other than `cookie:`/`set-cookie:`.
- **Impact:** Multi-token authorization schemes (e.g., `Authorization: Signature keyId=...`, `AWS4-HMAC-SHA256 ...`) or tab-delimited values redact only the scheme name, leaving the secret/signature visible in diagnostic ring buffers.
- **Remediation:** Add `"authorization:"` to `full_header_value` (redacting through `\r`, `\n`, or `"`) and skip both `b' '` and `b'\t'` after `:`.

#### SEC-04 (P2): Missing Audit Subject for Static Global API Keys
- **Location:** `crates/stream-http-core/src/auth.rs:108-112`
- **Root Cause:** `ApiKeyAuthPolicy::authorize` returns `TenantScope { subject: None, ... }`.
- **Impact:** Administrative or ingest mutations authenticated via static global API keys log `actor_subject = NULL`, weakening forensic attribution when multiple static keys are rotated.
- **Remediation:** Derive a non-secret identifier (e.g., `format!("api-key:{}", hex::encode(&entry.digest[..4]))`) and populate `subject: Some(...)`.

#### SEC-05 (P2): Intermediate Directory Symlinks Not Checked in Local Concat
- **Location:** `crates/stream-media/src/splitter.rs:273-280`
- **Root Cause:** `std::fs::symlink_metadata(&check_path)` inspects only the leaf file, not parent directories between `base_dir` and the leaf.
- **Impact:** If a local staging subdirectory is replaced with a symlink, FFmpeg's `concat` demuxer could traverse outside the intended workspace.
- **Remediation:** Canonicalize `base_dir` and `check_path` (or walk each relative path component with `symlink_metadata`) and verify the resolved path remains strictly within `base_dir`.

#### SEC-06 (P2): `ec2-compose` Blueprint Fails Hardened Startup Out-of-the-Box
- **Location:** `crates/streamctl/src/blueprints.rs:685-705`
- **Root Cause:** The generated `control-plane` service enables `STREAM_SECURITY__HARDENED: "true"` without setting `STREAM_SERVER__RATE_LIMIT_RPS` or mounting a custom `stream.toml`.
- **Impact:** Fails hardened startup validation (`rate_limit_rps = 0` is rejected unless `allow_unmetered_hardened = true`).
- **Remediation:** Add `STREAM_SERVER__RATE_LIMIT_RPS: "${STREAM_RATE_LIMIT_RPS:-60}"` and mount `./stream.toml:/etc/stream/stream.toml:ro` in the generated compose file.

## Performance & Reliability Audit

### Verified Baseline Controls
- **Bounded Manifest Cache & Singleflight Coalescing (`crates/stream-http-core/src/cache.rs`)**: Caps in-memory manifests at `2048` entries / `32 MiB`, uses monotonic `InvalidationEpochs` with an eviction floor so deleted videos cannot be resurrected by racing readers, and uses RAII `ManifestInflightGuard` singleflight channels to collapse cold-cache storms.
- **Bounded Token-Bucket Rate Limiter (`crates/stream-http-core/src/rate_limit.rs`)**: Caps state at `10,000` LRU buckets per plane (`rate_limit_rps` for Control Plane, separate `streams_rate_limit_rps` for Playback Plane), validates `trusted_proxies` CIDRs, and refreshes LRU recency on exhausted keys so throttled abusers cannot evict their own rate-limit state.
- **PostgreSQL Indexing & Pool Isolation (`0001_init.sql`, `0012_distributed_chunk_jobs.sql`, `crates/stream-core/src/config.rs:580`)**: Composite indexes cover tenant listing `(tenant_id, created_at DESC, id DESC)`, job lease polling `(status, next_run_at)` / `(status, lease_expires_at)`, and partial unique constraints enforce single stitch/chunk-index invariants per parent DAG. Worker processes use a separate `worker_max_connections` cap to avoid starving API pods.

### Open Performance & Stability Findings

#### PERF-01 (P1): Worker OOMKill (`Exit 137`) from RAM-Backed `/data/tmp` `tmpfs`
- **Location:** `docker-compose.production.yml:179-183`
- **Root Cause:** The `worker` service configures `mem_limit: 4g` while simultaneously mounting `/data/tmp` (`STREAM_TRANSCODER__RAW_STAGING_DIR`) as a `4g` `tmpfs` (plus `/tmp` at `128m`).
- **Impact:** In Docker/Linux cgroups, `tmpfs` pages are backed by RAM and accounted directly against the container's `mem_limit`. Staging a 2–3 GiB source upload + encoded intermediates in `/data/tmp` alongside FFmpeg (~450–900 MB RSS) will exhaust the 4 GiB cgroup limit and cause immediate kernel OOMKills (`Exit 137`) on medium/large videos.
- **Remediation:** Remove `/data/tmp` from `tmpfs` and back it with a disk-backed Docker volume or ephemeral host NVMe/EBS bind mount (`worker_staging:/data/tmp`).

#### PERF-02 (P1): Edge Signing TTL Not Clamped When `EdgeSigningMode::Auto` Is Active
- **Location:** `crates/stream-playback-api/src/routes.rs:1102-1110`
- **Root Cause:** `redirect_cache_policy_with_ttl` only clamps `raw_ttl` to `cloudfront_prefix_bucket_secs` when `delivery.edge_signing_mode == EdgeSigningMode::CloudFrontPrefix`, omitting `EdgeSigningMode::Auto`.
- **Impact:** Under `Auto` mode (the default when CloudFront signing credentials are present), `Cache-Control` TTLs can exceed the quantized CloudFront prefix bucket window, causing edge caches to serve expired prefix signatures (`403 Forbidden` segment spikes).
- **Remediation:** Include `EdgeSigningMode::Auto` whenever a CloudFront prefix signer is resolved (or pass a boolean `using_cloudfront_prefix: bool` from the caller).

#### PERF-03 (P1): Unretried PostgreSQL AB-BA Deadlock Paths
- **Locations:**
  - `crates/stream-queue/src/postgres.rs:730-842` (`enqueue_chunk_fanout`): Acquires `FOR UPDATE OF j` on `jobs`, then inserts child rows into `jobs` (which acquires `FOR KEY SHARE` on `videos` via foreign key `jobs.video_id -> videos.id`).
  - `crates/stream-metadata/src/postgres.rs:2356-2439` (`complete_deletion_job` & `complete_deletion_job_fenced`): Acquires row lock on `deletion_jobs` first, then `UPDATE videos`.
- **Impact:** Under concurrent video deletion/cancellation and chunk fan-out, transactions locking `videos -> jobs/deletion_jobs` can collide with these reverse-order paths, surfacing raw PostgreSQL `40P01` (`deadlock_detected`) failures instead of cleanly retrying.
- **Remediation:** Acquire `SELECT 1 FROM videos WHERE id = $1 FOR UPDATE` first to establish a canonical `videos -> child_table` lock hierarchy, and wrap both transactions in a bounded `40P01` retry loop (e.g., up to 3 attempts with jittered backoff).

#### PERF-04 (P2): Uninterruptible Source Download in Custom Python Worker
- **Location:** `examples/custom-python-worker/worker.py:152-159`
- **Root Cause:** The 64 KiB streaming download loop in `download_source` does not check `cancel_ev.is_set()` or `_SHUTDOWN_REQUESTED.is_set()`.
- **Impact:** Spot preemption (`SIGTERM`) or job cancellation cannot abort an in-flight large source download until the transfer completes or hits the 120s socket timeout.
- **Remediation:** Check `cancel_ev.is_set() or _SHUTDOWN_REQUESTED.is_set()` on each chunk iteration and raise a cancellation error so staging files are cleaned up immediately.

## Production Benchmark Audit & Live Measurements

### Empirical Local Transcode & CMAF Packaging Benchmarks
Executed via `scripts/benchmark_transcode.py --mode local` at commit `9a912ec` on `Linux x86_64`, **Intel Xeon 6985P-C (2 vCPU)**, **7.76 GiB RAM**, CPU `libx264` (`veryfast` preset), `ffmpeg` CMAF packager:

| Workload | Mode | Encode (ms) | Package (ms) | Total (ms) | Speed (x Real-Time) | Peak Single-Child RSS | Staging Disk |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Sample MP4 (`207.55s`, `720p,480p,360p`) | Single-pass | 41,422.0 | 227.4 | 41,727.2 | **4.97x** | 223.5 MB | 54.3 MiB |
| Sample MP4 (`207.55s`, `720p,480p,360p`) | Dist. (`4s` chunks, `parallel=2`) | 41,044.4 | 348.0 | 41,468.7 | **5.00x** | 208.9 MB | 78.5 MiB (+44.5%) |
| Synthetic 1080p 30fps (`10.0s`, `1080p..360p`) | Single-pass | 7,868.4 | 148.7 | 8,090.9 | **1.24x** | 456.9 MB | 36.8 MiB |
| Synthetic 1080p 30fps (`10.0s`, `1080p..360p`) | Dist. (`5s` chunks, `parallel=2`) | 8,299.0 | 149.5 | 8,534.0 | **1.17x** | 456.9 MB | 63.9 MiB (+73.8%) |

**Stage Breakdown (Synthetic 1080p Distributed Run):**
- `split_and_audio_ms`: `328.9 ms`
- `chunk_encode_ms`: `7,806.4 ms`
- `stitch_concat_ms`: `162.8 ms`
- `package_ms`: `149.5 ms`

### Capacity Sizing & Benchmark Harness Critique
1. **CPU Oversubscription in `docker-compose.production.yml:180,188`**: The production Compose file sets `cpus: 2.0` with `STREAM_TRANSCODER__MAX_CONCURRENT_JOBS: 2`. Based on the measured `1.24x` real-time throughput for a single 4-rung 1080p job on 2 vCPUs, running 2 concurrent 1080p jobs on 2 vCPUs degrades per-job speed to ~`0.6x` real-time. Align with `usage-docs/09-system-design-scalable-video-platform.md:109` (`1` job per `2–4 vCPU`): set `STREAM_TRANSCODER__MAX_CONCURRENT_JOBS: 1` for 2-vCPU containers or raise `cpus: 4.0`.
2. **Distributed Chunking Trade-Offs**: On a single 2-vCPU node, distributed chunking adds `5.5%` wall-clock overhead on short 1080p inputs and `+45%` to `+74%` peak staging disk due to intermediate MKV chunks and stitched MP4 copies. Enable distributed chunking only when fanning out across multiple independent worker pods on longer assets (where `duration >> split + stitch + network transfer`).
3. **Benchmark Harness RSS Undercounting (`scripts/benchmark_transcode.py:198-200`)**: `measure_children_peak_rss_mb()` uses `resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss`, which reports the maximum RSS of a **single** child process over the entire script lifetime (including synthetic input generation). Under `--parallel-chunks 2`, aggregate concurrent FFmpeg RAM is ~`2x` the reported number (~`750–900 MB` for 1080p). For accurate container memory sizing, sample cgroup `memory.peak` or sum `/proc/<pid>/status` `VmRSS` across active children.
4. **Unverified Live Production SLOs**: The documented SLOs in `usage-docs/09-system-design-scalable-video-platform.md:143-145` — Control API `p99 < 150ms` (`< 0.5%` error rate) and Playback `master.m3u8` `p99 < 80ms` (`stream_cache_lookups_total` hit ratio `> 85%`) — must be validated against a compiled release cluster using `scripts/benchmark_transcode.py --mode api`, `scripts/e2e_three_plane_chaos.py`, and an HTTP load generator (e.g., `k6` or `wrk`).

## Pre-Production Sign-Off Checklist

- [ ] **PERF-01**: Replace `/data/tmp` `tmpfs` with a disk-backed volume in `docker-compose.production.yml` and align `MAX_CONCURRENT_JOBS` to `1` per `2–4 vCPU`.
- [ ] **SEC-01**: Guard `apply_query_token_post_cache` in `get_manifest_mpd` on `post_cache_base.is_none()`.
- [ ] **PERF-02**: Clamp `cloudfront_prefix_bucket_secs` for `EdgeSigningMode::Auto` in `redirect_cache_policy_with_ttl`.
- [ ] **PERF-03**: Enforce `videos`-first locking or add bounded `40P01` deadlock retry in `enqueue_chunk_fanout` and `complete_deletion_job*`.
- [ ] **SEC-02**: Fix `refreshCoreTelemetry()` / `signIn()` ordering in `web/admin/js/main.js` so login errors surface and initial telemetry renders.
- [ ] **P2 Hardening**: Patch `diagnostics.rs` (`Authorization:` redaction), `auth.rs` (static key fingerprint subject), `splitter.rs` (intermediate symlink containment), `blueprints.rs` (`ec2-compose` rate limit + config mount), and `worker.py` (interruptible `download_source`).
- [ ] **Live Release Gate**: Run `cargo test --workspace`, `scripts/e2e_three_plane_chaos.py`, and `scripts/benchmark_transcode.py --mode api` against staging to verify API/Playback p99 SLOs and CDN cache hit ratio (`> 85%`).
