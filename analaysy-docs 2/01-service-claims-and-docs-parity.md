# 01 — Service Claims Validation, Docs Parity, Scripts & Example Worker Audit

Audited against `README.md`, all 14 files in `usage-docs/`, `stream.example.toml`, `scripts/*`, and `examples/custom-python-worker/worker.py` at commit `fbd28b7`.

## 1. Service Claims vs. Codebase Reality Matrix

| Claim | Source Docs | Verdict | Exact Code Evidence & Production Gaps |
| --- | --- | --- | --- |
| **Hardened mode fails closed on insecure setups** | `README.md:196-207`, `usage-docs/05:44-76` | **Partially True** | `crates/stream-core/src/config.rs:1938-2026` enforces `public_expose_admin = false`, Postgres TLS, Redis TLS, non-zero `rate_limit_rps`, and blocks private endpoints and wildcard CORS when admin auth is active. **Gaps:** Still permits `allow_public_streams = true`, SQLite, unauthenticated `/metrics`, plaintext `http://` for webhooks/S3/queue bridges/OTLP, `enable_hsts = false`, and 1-char API/metrics/bridge secrets (`config.rs:1505, 1655, 1676-1681, 1793-1801, 2095-2122`). Generated `streamctl` blueprints fail hardened startup (`blueprints.rs:396-408, 562-571`). |
| **3-plane isolation (`control-plane`, `playback`, `worker`)** | `README.md:59-88`, `usage-docs/00:10-20`, `usage-docs/09:1-60` | **Verified** (binaries) / **Broken** (shipped manifests) | `stream-api/src/routes/mod.rs:208` excludes playback routes from control plane, and `stream-worker` rejects non-worker modes (`stream-worker.rs:80`). **Breaks:** In hardened dual-listener mode, `/v1/internal/workers/*` moves off `:8080` to `:9090` (`routes/mod.rs:129-131, 170-175, 216-219, 228`), breaking `docker-compose.production.yml:186` and `usage-docs/12:180-182, 265, 285` (`404` on all worker claims). `streamctl` `ec2-compose` couples `worker` to `STREAM_DATABASE__URL` + `STREAM_MASTER_KEY` (`blueprints.rs:685-729`), contradicting `README.md:198`. |
| **HLS + MPEG-DASH + AES-128 packaging** | `README.md:19, 83`, `usage-docs/06:124-136` | **False for DASH+AES-128** | `ShakaPackager` outputs CMAF HLS + DASH (`packager.rs:113-119`), **but rejects all encryption** (`packager.rs:70-75`). When `encryption_mode = "aes-128"`, `AutoPackager` silently falls back to `FfmpegHlsFallbackPackager` (`packager.rs:387-396`), dropping DASH (`has_dash: false`, `dash_manifest_rel_path: None` at `packager.rs:285-291`) and switching HLS from CMAF fMP4 to legacy MPEG-TS. |
| **Official GHCR `worker` image supports GPU (NVENC/QSV/VAAPI)** | `README.md:83`, `usage-docs/10:175-177, 288-297` | **False** | `Dockerfile:70-83` builds `worker-base` on `debian:bookworm-slim` with only stock apt `ffmpeg` + musl Shaka `packager` v3.9.3. Contains **zero** CUDA/NVENC runtime libs, Intel QSV (`intel-media-va-driver-non-free`), or VAAPI drivers (`libva-drm2`/`mesa-va-drivers`). `buildspec.yml:14, 65-71` builds no GPU variant. |
| **Distributed split → chunk → stitch transcoding** | `README.md:20, 33`, `usage-docs/06:75-86`, `usage-docs/10:130-137` | **Fragile** | End-to-end orchestration is wired (`manifest.rs:534-549`, `internal_workers.rs:761-789, 2196, 2357`), but per-chunk `setpts=PTS-STARTPTS` + `-fps_mode cfr` causes cumulative A/V drift (`transcoder.rs:323-328, 1878-1881`), failed chunks never cancel sibling chunks (`control_client.rs:1862-1940`), and `tmp_chunks/` leaks on stitch failure/cancellation (`control_client.rs:2120-2135`). |
| **Multi-cloud BYOS (`s3`, `r2`, `gcs`, `azblob`, MinIO, local)** | `README.md:18, 29`, `usage-docs/05` | **Uneven** | Compiled into default release binary (`stream-storage/Cargo.toml:8`). However, `cluster.rs:1131-1137` rejects empty `access_key_id` for GCS (forcing dummy credentials), `GcsV4SignedUrlSigner` lacks multipart presigning (`factory.rs:429-446`), `AzureBlobSasSigner` corrupts concurrent multipart uploads (`factory.rs:251-318`), and `build_s3_operator` ignores `s3_virtual_host_style` (`lib.rs:251-284`). |
| **Zero-hop CDN (`presigned_get`, `cloudflare_hmac`, `cloudfront_prefix`)** | `README.md:34`, `usage-docs/03`, `usage-docs/06:95-120` | **Partially True** | Redirect/edge signing engine works (`config.rs:359-386`). **Gaps:** `CloudflareHmacSigner` omits `scheme://host` (cross-host replay across tenants, `edge.rs:64-79`), CloudFront Signed Cookies are unimplemented, and `usage-docs/12:61, 78` sets conflicting `direct_segment_uris: true` + `suppress_unsigned_direct_urls: true` (silently disabling zero-hop delivery per `manifest.rs:573, 1109`). |
| **Redis Streams & HTTP Bridge scaling** | `usage-docs/06:65-74`, `usage-docs/10:90-105` | **Degraded** | `RedisStreamsBroker` (`broker.rs:697-1069`) serializes all `XREADGROUP BLOCK` calls on a single `read_conn` mutex (`broker.rs:707-708, 1106-1143`) and tears down the TCP/TLS socket on every `tokio::select!` local wakeup (`broker.rs:1681-1713`). Remote DB-less `stream-worker` polls Control Plane HTTP, not Redis Streams directly. |
| **Scale-to-zero workers (ECS / K8s / Serverless)** | `usage-docs/10:190-270` | **Partially True** | Push-only `ecs_task` and CPU-only `kubernetes_job` work until the 32-permit dispatch semaphore saturates or an API call throttles—at which point jobs stall permanently in `pending` (`dispatch/mod.rs:344-399`, `maintenance.rs:87-149`). K8s Jobs lack GPU/Spot tolerations (`kubernetes.rs:233-252`), and `worker-http` blocks synchronously (`internal_workers.rs:3240`). |

## 2. Documentation Parity & Operational Contradictions

1. **Hardened `:8080` vs `:9090` Worker Control Port Mismatch (P0)**:
   - `README.md:73`, `usage-docs/09:45`, `usage-docs/10:285`, and `usage-docs/12:180-182, 265, 285` route `/v1/internal/workers/*` to port `:8080`.
   - In code (`stream-api/src/routes/mod.rs:129-131, 170-175, 216-219, 228`), when `hardened = true` and `public_expose_admin = false` with `admin_listen_addr = 0.0.0.0:9090`, internal worker routes are mounted **exclusively** on `:9090` (`:8080` returns `404`).
2. **Self-Canceling Demo `cluster.yaml` Flags (P2)**:
   - `usage-docs/12:61` sets `direct_segment_uris: true`, while `usage-docs/12:78` sets `suppress_unsigned_direct_urls: true`. Per `stream-api/src/routes/manifest.rs:573, 1109`, `suppress_unsigned_direct_urls: true` forces `direct_segment_uris = false`, silently negating zero-hop delivery.
3. **Invalid Webhook Envelope Enum Name (P1)**:
   - `usage-docs/06:59` documents `webhook_envelope_mode: signed_execution_envelope`, but `stream-worker/src/adapters/http_webhook.rs:122-125` only recognizes `"signed_stateless"` and `"signed_job_token"`. Unrecognized strings silently fall back to `"db_poll"`.
4. **Hardcoded AWS Account ID in Public Docs (P2)**:
   - `usage-docs/01:61` contains a real AWS Account ID (`735235877772.dkr.ecr.us-east-1.amazonaws.com/...`) instead of `<ACCOUNT_ID>`.
5. **Inconsistent `worker-http` Port & `/playback-session` Ingress Routing (P2)**:
   - `usage-docs/00:16` lists `worker-http` on `:8080`, whereas `streamctl/src/blueprints.rs:643` uses `STREAM_SERVER__PORT=8081`.
   - `usage-docs/09:44` routes `/v1/videos/*/playback-session` to `stream-playback`, while `README.md:72-73`, `usage-docs/10:75`, and `usage-docs/12:310-321` omit it from playback routing.
6. **Incomplete `stream.example.toml` & Undocumented Env Var (P2)**:
   - `stream.example.toml` omits `[queue]`, `transcoder.distributed_chunking`, `transcoder.distributed_split_min_secs`, `transcoder.encryption_mode`, `transcoder.encode_preset`, `transcoder.max_fps`, `server.streams_rate_limit_rps`, and `observability.worker_metrics_listen_addr`.
   - `STREAM_CONTROL_PLANE_INTERNAL_URL` (`dispatch/mod.rs:296-323`) is undocumented in `usage-docs/01`.
7. **Awkward Command Path in `README.md:275` (P2)**:
   - `python3 -B usage-docs/../scripts/verify_docs_parity.py --self-test` should be `python3 -B scripts/verify_docs_parity.py --self-test`.

## 3. Audit of `examples/custom-python-worker/worker.py`

Although `--self-test` passes, static review uncovered **7 production bugs** in the reference external worker:

1. **Heartbeat thread crash (`worker.py:247` vs `261`)**: `shutil.disk_usage(work)` runs outside the `try:` block; any transient `OSError`/`FileNotFoundError` kills the heartbeat thread silently, causing lease expiration mid-transcode.
2. **Retry storm on permanent errors (`worker.py:226, 279-280, 394`)**: Encrypted jobs and sourceless/corrupt files raise `RuntimeError`, caught by `except Exception` and reported with `"retryable": True`—burning all retries on unrecoverable inputs.
3. **Full-file RAM buffering on upload (`worker.py:341, 344`)**: `local_file.read_bytes()` loads each output file wholly into memory before `PUT`, risking OOM on large CMAF/single-file outputs.
4. **Missing auth header on relative `put_url` (`worker.py:338-341`)**: Unlike `download_source` (`worker.py:152-154`), presigned `put_url` omits `Authorization: Bearer {job_token}` when the control plane returns a same-origin relative URL without `?token=`.
5. **Hardcoded 24fps GOP (`worker.py:309`)**: `-g 48 -keyint_min 48` alongside `-hls_time 2` creates misaligned segment boundaries on 30fps and 60fps sources.
6. **Ignores ABR ladder (`worker.py:317-320`)**: Ignores `manifest["transcode"]["profiles"]`, hardcoding a single `360p` rung (`avc1.64001f`, `has_dash: False`).
7. **Wrong telemetry mode (`worker.py:251, 474`)**: Reports `"worker_mode": "worker-http"` even though it is a polling `worker`.

## 4. Audit of `scripts/*`

- **`scripts/start-local.sh:76, 92, 117-122`**: Depends on `lsof` (absent on minimal Linux images) with `2>/dev/null || true`, causing silent `--stop`/`--status` false negatives; exits `0` even when the target port is already occupied by an unrelated process.
- **`scripts/verify_docs_parity.py`**: Passes at `fbd28b7`, but only checks that normalized route strings appear *somewhere* in `usage-docs/*.md`. It does not validate HTTP methods, enum values (`signed_execution_envelope` vs `signed_stateless`), `:8080` vs `:9090` hardened port wiring, or conflicting `cluster.yaml` flags.

## 5. Remediation Actions

- **P0:** Fix `:8080` → `:9090` in `usage-docs/12`, `README.md:73`, `usage-docs/09:45`, and `usage-docs/10:285`; either build a real `worker-gpu` image or update GPU container claims in `README.md:83` and `usage-docs/10:175-177, 288-297`.
- **P1:** Fix `webhook_envelope_mode` in `usage-docs/06:59` (`signed_stateless`), explicitly document AES-128 + DASH mutual exclusivity in `README.md:19` and `usage-docs/06:124-136`, and fix all 7 bugs in `examples/custom-python-worker/worker.py`.
- **P2:** Resolve conflicting flags in `usage-docs/12:61, 78`, scrub `735235877772` in `usage-docs/01:61`, complete `stream.example.toml`, document `STREAM_CONTROL_PLANE_INTERNAL_URL`, harden `scripts/start-local.sh`, and extend `verify_docs_parity.py` to validate `cluster.yaml` examples against `stream-core`'s schema and check hardened port alignment.
