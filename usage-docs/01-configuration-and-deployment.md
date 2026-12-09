# 01 — Configuration, Environment Variables & Deployment Modes

Configuration is loaded in strict precedence order:
1. Built-in code defaults (`AppConfig::default()`)
2. TOML file (`--config <PATH>`, or `./stream.toml` in the working directory if present)
3. Environment variables prefixed with `STREAM_` using `__` as the nested section separator (e.g., `STREAM_SERVER__PORT=9090`, `STREAM_STORAGE__BACKEND=s3`)
4. Explicit `stream-server` CLI flags (`--mode`, `--otlp-endpoint`, etc.)

---

## 1. Binaries & `stream-server` CLI Flags

Four deployment binaries exist alongside the monolithic `stream-server` entrypoint:
- **`stream-control-plane`**: Control Plane API, `/admin/` UI, `/v1/internal/workers/*`, DB migrations, and leader maintenance (`--config`, `--web-dir`, `--otlp-endpoint`, `--healthcheck`).
- **`stream-playback`**: Lean edge streaming plane (`/streams/*`, `/watch/*`, `/v1/videos/{id}/abr-config`) with zero FFmpeg or DB migrations (`--config`, `--otlp-endpoint`, `--healthcheck`).
- **`stream-worker`**: Worker Plane (`--mode worker|worker-once|worker-http`, `--control-plane-url`, `--control-token`) supporting DB-less HTTPS operation or direct DB polling without running migrations or `HotReloadableAuthPolicy`.
- **`stream-server`**: Unified binary supporting every `--mode` (`all` default composes Control Plane + Playback + Worker for single-node dev).

### `stream-server` CLI Flags

| Flag | Env Equivalent | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `--config <PATH>` | — | Optional | Auto-detect `./stream.toml` | Explicit TOML config file path. Fails startup if explicit file does not exist. |
| `--mode <MODE>` | `STREAM_SERVER__MODE` | Optional | `all` | One of `all`, `api`, `worker`, `worker-once`, `worker-http`. |
| `--job-id <ID>` | `STREAM_JOB_ID` | Conditional | `None` | Required (or `--claim-next`) in `worker-once` mode; runs one specific job and exits. Cannot be combined with `--claim-next`. |
| `--claim-next` | `STREAM_CLAIM_NEXT` (`1`/`true`/`yes`) | Conditional | `false` | Required (or `--job-id`) in `worker-once` mode; claims one queued job and exits cleanly when empty. |
| `--web-dir <DIR>` | — | Optional | `./web` | Directory containing static player and `/admin` dashboard assets. |
| `--otlp-endpoint <URL>` | `STREAM_OBSERVABILITY__OTLP_ENDPOINT` | Optional | `None` | OpenTelemetry OTLP/HTTP trace exporter URL. |
| `--healthcheck` | — | Optional | `false` | Probes local `http://127.0.0.1:<port>/healthz` (`STREAM_SERVER__PORT`, `--config`, or `8080`) and exits `0` (`200 OK`) or `1` for container `HEALTHCHECK` without `curl`. Supported on `stream-server`, `stream-control-plane`, and `stream-playback`. |

### Server Execution Modes (`--mode`) & Container Targets

| Mode | Purpose | When to Use |
| :--- | :--- | :--- |
| `all` | HTTP API + Admin UI + embedded worker loop | Single-node deployments, local testing, small instances. |
| `api` | Control Plane + Delivery HTTP only (+ background stale unclaimed job dispatch watchdog every 30s) | Auto-scaled web/API pods delegating transcoding to ECS, Kubernetes, Lambda/Webhook, or remote worker nodes. |
| `worker` | Long-running queue polling worker + optional worker Prometheus metrics listener | Auto-scaled EC2/VM/container GPU/CPU worker fleets. |
| `worker-once` | Claims and processes one job (`--claim-next` or `--job-id`) then exits | Serverless containers (AWS ECS `RunTask`, Kubernetes `Job`, Cloud Run Jobs). |
| `worker-http` | Stateless HTTP serverless worker listener (`POST /invoke` with `SignedExecutionEnvelope`) | Event-driven HTTP worker invocations behind internal dispatch bridges. |

#### 4-Target Multi-Arch Container Packaging (`Dockerfile` & `docker-compose.production.yml`)
The repository [`Dockerfile`](../Dockerfile) pins base images by `@sha256:` digest and builds 4 non-root (`10001:10001`) runtime targets:
- `control-plane`: `stream-control-plane` + `streamctl` + `/app/web/` (built-in `CMD ["stream-control-plane", "--healthcheck"]`; zero `ffmpeg` / `packager`).
- `playback`: `stream-playback` edge delivery plane (`CMD ["stream-playback", "--healthcheck"]`; zero `ffmpeg` / `web/`).
- `worker`: `stream-worker` + `ffmpeg` + `ffprobe` + Shaka `packager` (`HEALTHCHECK NONE`).
- `all-in-one`: unified `stream-server` + `streamctl` + `/app/web/` + media toolchain (`CMD ["stream-server", "--healthcheck"]`).

[`docker-compose.production.yml`](../docker-compose.production.yml) runs the full 3-plane PostgreSQL stack with `read_only: true`, `cap_drop: [ALL]`, `no-new-privileges:true`, `10001:10001` non-root UID/GID, bounded `tmpfs` scratch mounts, and shared `STREAM_MASTER_KEY` or `[kms]` settings forwarded identically to both `control-plane` and `playback`.

#### Prebuilt Images (GitHub Container Registry & AWS CodeBuild / ECR)
- **GitHub Container Registry (GHCR, published by [`.github/workflows/publish-images.yml`](../.github/workflows/publish-images.yml) on `main` pushes and `v*` tags):**
  - `ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main` (or `:latest`, `:sha-<commit>`)
  - `ghcr.io/ayushkumar0602/video-streaming-service-playback:main` (or `:latest`, `:sha-<commit>`)
  - `ghcr.io/ayushkumar0602/video-streaming-service-worker:main` (or `:latest`, `:sha-<commit>`)
  - `ghcr.io/ayushkumar0602/video-streaming-service-all-in-one:main` (or `:latest`, `:sha-<commit>`)
- **AWS CodeBuild & Amazon ECR ([`buildspec.yml`](../buildspec.yml)):**
  - CodeBuild project `video-streaming-service-images` (`us-east-1`, `aws/codebuild/standard:7.0`, `privilegedMode: true`) builds all 4 targets from [`Dockerfile`](../Dockerfile) and pushes to `735235877772.dkr.ecr.us-east-1.amazonaws.com/video-streaming-service:<target>-latest` (and optional GHCR mirror when `GHCR_USERNAME` + `GHCR_TOKEN` are supplied via Secrets Manager).

---

## 2. Standalone Environment Variables (Outside `STREAM_*__`)

| Variable | Required? | Purpose |
| :--- | :--- | :--- |
| `STREAM_MASTER_KEY` | **Required in production** (or set `security.allow_plaintext_dev_secrets = true`) | AEAD key encrypting/decrypting stored S3/R2/Auth secrets and deriving AES-128 media content keys (`>= 32` chars or 32-byte key / hex). |
| `STREAM_MASTER_KEY_ID` | Optional | Key identifier tagged on encrypted secret envelopes. |
| `STREAM_WORKER_CONTROL_TOKEN` | Conditional (`>= 32` bytes) | Dedicated shared Bearer token authenticating DB-less remote workers on `POST /v1/internal/workers/jobs/claim` (and `stream-worker --control-token`). **Cannot** fall back to `[webhooks].secret` or `[auth].jwt_hs256_secret`. |
| `STREAM_DISPATCH_WEBHOOK_SECRET` | Optional (`>= 32` bytes; fallback for `STREAM_MASTER_KEY` on dispatch/worker-http HMAC signing) | Signs outgoing dispatch webhooks (`SignedExecutionEnvelope`), authenticates `--mode worker-http` `/invoke`, and validates `worker-control` requests (`>= 32` bytes strictly enforced; excludes `webhooks.secret` and `jwt_hs256_secret`). |
| `STREAM_CONTROL_PLANE_URL` | Optional (`stream-worker` HTTP mode) | When set, `stream-worker` uses `HttpWorkerControlClient` over HTTPS instead of connecting directly to PostgreSQL/SQLite or requiring `STREAM_MASTER_KEY`. |
| `STREAM_WORKER__EXECUTOR_KIND` | Optional | Sets the `executor_kind` label reported in `/v1/admin/workers` (defaults to `"worker-once"` in one-shot mode, `"remote_http"` over HTTPS, or `"embedded"` in daemon mode). |
| `AWS_ACCESS_KEY_ID` / `S3_ACCESS_KEY_ID` | Conditional (`storage.backend = "s3"`) | Primary S3/R2/Spaces access key (or IAM instance/task role when omitted on AWS). |
| `AWS_SECRET_ACCESS_KEY` / `S3_SECRET_ACCESS_KEY` | Conditional (`storage.backend = "s3"`) | Primary S3/R2/Spaces secret key. |
| `AWS_SESSION_TOKEN` | Optional | Temporary STS session token for AWS credentials. |
| `VAAPI_DEVICE` | Optional (`transcoder.accel = "vaapi"`) | Linux render node path (e.g. `/dev/dri/renderD128`). |

---

## 3. TOML Sections & Parameters Reference

All sections are **optional** unless marked conditional below (built-in defaults allow zero-config local startup).

### `[server]` (`STREAM_SERVER__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `host` | `String` | `"0.0.0.0"` | Bind IP address. Non-loopback requires `allow_unauthenticated_admin = true` if `protect_admin_routes = false` or no admin credentials are configured (`auth.mode = "disabled"` without `admin_bootstrap_token`). |
| `port` | `u16` | `8080` | Must be `> 0`. |
| `mode` | `String` | `"all"` | `"all"`, `"api"`, `"worker"`, `"worker-once"`, `"worker-http"`. |
| `cors_allowed_origins` | `Vec<String>` (or comma-sep string) | `["*"]` | Wildcard `"*"` is **rejected** when `security.hardened = true` and `auth.mode != "disabled"`. |
| `max_upload_bytes` | `u64` | `5368709120` (5 GiB) | Max raw upload size (`tus-max-size`). |
| `chunk_idle_timeout_secs` | `u64` | `30` | Must be `> 0`. |
| `upload_expiry_secs` | `u64` | `172800` (48h) | Incomplete upload session lifetime before reaper cleanup. Overridable live by `retention.upload_retention_secs`. |
| `enable_upload_resumption` | `bool` | `true` | Allows client resumption across retries via `upload_fingerprint`. |
| `rate_limit_rps` | `u32` | `0` (`disabled`) | Control-plane token bucket RPS per tenant/client IP (`0` disables). |
| `rate_limit_burst` | `u32` | `60` | Must be `> 0` when `rate_limit_rps > 0`. |
| `streams_rate_limit_rps` | `u32` | `0` (`disabled`) | High-throughput per-IP token-bucket RPS on `/streams/{id}/*` delivery routes (`0` disables). |
| `streams_rate_limit_burst` | `u32` | `300` | Burst capacity for `/streams/{id}/*` rate limiter (must be `> 0` when `streams_rate_limit_rps > 0`). |
| `trusted_proxies` | `Vec<String>` | `[]` | Reverse proxy IPs/CIDRs trusted for `X-Forwarded-For` / `X-Real-IP`. |
| `shutdown_grace_secs` | `u64` | `15` | HTTP graceful connection drain timeout on SIGTERM/SIGINT. |
| `readiness_timeout_ms` | `u64` | `1000` | Timeout for `GET /healthz/ready` DB check. |

### `[storage]` (`STREAM_STORAGE__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `backend` | `String` | `"local"` | `"local"`, `"s3"` (AWS S3, R2, MinIO, Spaces), `"azblob"` (feature `azblob`), or `"gcs"` (feature `gcs`). |
| `local_root` | `String` | `"./data/storage"` | Directory used when `backend = "local"`. |
| `s3_bucket` | `Option<String>` | `None` | Bucket or container name (required when `backend` is `"s3"`, `"azblob"`, or `"gcs"`). |
| `s3_region` | `Option<String>` | `Some("us-east-1")` | e.g. `"us-east-1"`, or `"auto"` for R2. |
| `s3_endpoint` | `Option<String>` | `None` | Custom S3-compatible endpoint URL. SSRF-validated against private IPs unless `allow_private_endpoints = true`. |
| `public_base_url` | `Option<String>` | `None` | CDN/public origin URL (e.g. `"https://cdn.example.com"`). Used by zero-hop direct manifests & `307` redirects. |
| `delete_raw_after_ready` | `bool` | `false` | Set `true` in production to reclaim raw source object storage immediately after packaging succeeds. |
| `redirect_segments_to_public_url` | `bool` | `false` | Controls `307 Temporary Redirect` fallback on `/streams/{id}/*` binary chunks (runtime overridable in `RuntimePolicy.edge_delivery`). |
| `signed_url_ttl_secs` | `u64` | `300` | Signed edge/presigned URL lifetime in seconds (must be `> 0` in TOML; `15..=3600` when configured via RuntimePolicy/StorageProfile). |
| `edge_signing_mode` | `String` | `"auto"` | `"auto"`, `"none"`, `"presigned_get"`, `"cloudflare_hmac"`, `"cloudfront_signed_url"`, `"cloudfront_prefix"`. Runtime overridable in `RuntimePolicy.edge_delivery`. |
| `edge_hmac_secret` | `Option<String>` | `None` | Required (`>= 32` bytes, `MIN_HMAC_SECRET_BYTES`) when `edge_signing_mode = "cloudflare_hmac"` (also validated `>= 32` bytes whenever set). |
| `cloudfront_key_pair_id` | `Option<String>` | `None` | Required when `edge_signing_mode` is `"cloudfront_signed_url"` or `"cloudfront_prefix"`. |
| `cloudfront_private_key_pem` | `Option<String>` | `None` | PKCS#1 or PKCS#8 RSA private key PEM for CloudFront canned/prefix signing. |
| `allow_private_endpoints` | `bool` | `false` | Allows private/loopback S3/CDN endpoints (for MinIO/localstack). Keep `false` in multi-tenant production. |

### `[database]` (`STREAM_DATABASE__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `url` | `String` | `"sqlite://./data/stream.db?mode=rwc"` | Supports `sqlite://...` or PostgreSQL `postgres://...` / `postgresql://...`. |
| `max_connections` | `u32` | `16` | API/All DB connection pool cap. |
| `worker_max_connections` | `Option<u32>` | `None` (uses compact pool) | Dedicated pool cap for `worker` / `worker-once` / `worker-http` modes. |
| `acquire_timeout_secs` | `u64` | `5` | Pool checkout timeout. |
| `statement_timeout_secs` | `u64` | `30` | PostgreSQL per-statement timeout. |
| `connect_retry_max_wait_secs` | `u64` | `30` | Startup exponential backoff ceiling when DB is warming up. |

### `[transcoder]` (`STREAM_TRANSCODER__*`)

Note: Most pipeline fields can be overridden live without restart via `RuntimePolicy` (`media_defaults`) or Admin UI (`Compute & Pipeline`).

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `accel` | `String` | `"auto"` | `"auto"`, `"videotoolbox"`, `"nvenc"`, `"qsv"`, `"vaapi"`, `"cpu"`. Probes device/filter support at runtime (`scale_cuda`/`scale_qsv`/`scale_vaapi` zero-copy when supported) and falls back cleanly to CPU `libx264`. |
| `packager` | `String` | `"auto"` | `"auto"` (Shaka if available else FFmpeg), `"shaka"`, `"ffmpeg"`. |
| `packaging_layout` | `String` | `"single_file"` | `"single_file"` (VOD byte-range `.mp4`) or `"multi_segment"` (`.m4s` chunk files). |
| `max_concurrent_jobs` | `usize` | `2` | Worker concurrency semaphore limit. |
| `segment_duration_secs` | `u32` | `2` (static) / `4` (`RuntimePolicy`) | CMAF segment duration in seconds (`1..=60` in `RuntimePolicy`; static TOML requires an exact multiple of `keyframe_interval_secs`). |
| `keyframe_interval_secs` | `u32` | `2` | Forced GOP alignment interval. |
| `chunk_split_min_duration_secs` | `u32` | `0` (`disabled`) | Minimum video length (s) before single-worker GOP-split parallel chunk transcoding activates. |
| `chunk_segment_secs` | `u32` | `20` | Target chunk length (s) when split transcoding is enabled (`>= keyframe_interval_secs`). |
| `chunk_max_parallel` | `usize` | `2` | Max parallel chunk encodes per job (`>= 1`). |
| `distributed_chunking` | `bool` | `false` | Enables multi-worker distributed GOP chunk DAG (`split -> parallel chunk sub-jobs -> stitch`) over `/v1/internal/workers/jobs/*`. |
| `distributed_split_min_secs` | `u64` | `300` | Minimum source duration (s) before distributed GOP chunking activates (`>= 1`). |
| `profiles` | `Vec<String>` | `["360p","480p","720p","1080p"]` | Built-ins: `"360p"`, `"480p"`, `"720p"`, `"1080p"`, `"1440p"`, `"2160p"`, plus keys in `[transcoder.custom_profiles.*]`. |
| `raw_staging_dir` | `String` | `"./data/tmp"` | Local scratch directory for staging & intermediate fMP4 outputs. |
| `min_free_staging_bytes` | `u64` | `536870912` (512 MiB) | Disk pressure safety guard; workers skip claiming new jobs below threshold (`0` disables). |
| `remux_if_compatible` | `bool` | `false` | Fast lossless remux when source already matches H.264/AAC target rung. |
| `encryption_mode` | `String` | `"none"` | `"none"` or `"aes128"` (`"cenc_clear_key"` is unsupported and rejected with validation error). |
| `encode_preset` | `String` | `"veryfast"` | Accepts `"ultrafast"`, `"superfast"`, `"veryfast"`, `"faster"`, `"fast"`, `"medium"`, `"slow"`, `"slower"`, or `"veryslow"`. `stream-media` maps these internally to NVENC `p1`..`p7` on CUDA/NVENC (`validate_encode_preset` rejects raw `p1`..`p7` strings in TOML/YAML). |
| `ffmpeg_threads` | `usize` | `0` (`auto`) | FFmpeg `-threads` cap per encode. |
| `max_fps` | `Option<u32>` | `None` | Optional output framerate ceiling (`1..=240` fps; `None` preserves source fps clamped to `15..=60`). |
| `probe_timeout_secs` | `u64` | `60` | Wall-clock timeout in seconds for sandboxed `ffprobe` / capability checks (`> 0`). |
| `transcode_timeout_secs` | `u64` | `7200` | Wall-clock timeout in seconds per `ffmpeg` / `packager` invocation before `-pgid SIGKILL` (`> 0`). |
| `custom_profiles.<name>` | Table | `{}` | Each entry defines `max_width`, `max_height`, `crf`, `maxrate_kbps`, `audio_kbps`. |

### `[queue]` (`STREAM_QUEUE__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `backend` | `String` | `"sql"` | `"sql"` (Postgres/SQLite polling + `LISTEN job_enqueued`), `"redis_streams"` (`XADD`/`XGROUP`/`XREADGROUP`/`XACK`), or `"http_bridge"`. |
| `redis_url` | `Option<String>` | `None` | Required for `"redis_streams"` (`redis://` or `rediss://`). Credentials redacted in debug logs. |
| `redis_stream_key` | `String` | `"stream:transcode:jobs"` | Redis Stream key name. |
| `redis_consumer_group` | `String` | `"stream-workers"` | Redis Streams consumer group name. |
| `redis_consumer_name` | `Option<String>` | `None` | Optional consumer identifier (defaults to instance/worker hostname). |
| `redis_tls` | `bool` | `false` | Forces TLS even on `redis://` URLs (`rediss://` enables TLS automatically). |
| `bridge_publish_url` / `bridge_receive_url` / `bridge_ack_url` | `Option<String>` | `None` | Webhook queue URLs when `backend = "http_bridge"`. SSRF-validated unless `allow_private_endpoints = true`. |
| `bridge_auth_token` | `Option<String>` | `None` | Bearer token attached to HTTP queue bridge calls (redacted in `Debug`). |
| `allow_private_endpoints` | `bool` | `false` | Permits loopback/private bridge endpoints in dev/VPC deployments. |

### `[webhooks]` (`STREAM_WEBHOOKS__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `url` | `Option<String>` | `None` | Global fallback webhook URL for `video.ready` and `video.failed` events (expired uploads emit `video.failed` with error `"upload expired"`). Overridden per-video via `POST /v1/videos`. |
| `secret` | `Option<String>` | `None` | HMAC-SHA256 signing secret (`X-Stream-Signature: sha256=<hex>` alongside `X-Stream-Timestamp: <unix>`, signed over `{ts}.{body}`). |
| `timeout_secs` | `u64` | `5` | HTTP delivery timeout per attempt. |
| `max_retries` | `u32` | `3` | Outbox retries with exponential backoff before dead-lettering. |
| `allow_private_urls` | `bool` | `false` | Allows private/loopback webhook destinations. Keep `false` in production. |

### `[auth]` (`STREAM_AUTH__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `mode` | `String` | `"disabled"` | `"disabled"`, `"api_key"`, `"jwt"`, `"oidc"`. Hot-reloadable via DB/UI. |
| `api_keys` | `Vec<{key, tenant_id, roles}>` | `[]` | Static API keys; dynamic revocable keys live in DB via `/v1/admin/auth/keys`. |
| `jwt_hs256_secret` | `Option<String>` | `None` | `>= 32` bytes when `mode = "jwt"`. |
| `jwt_issuer` | `Option<String>` | `None` | Expected JWT `iss` claim. |
| `jwt_audience` | `Option<String>` | `None` | Expected JWT `aud` claim. |
| `oidc_jwks_uri` | `Option<String>` | `None` | HTTPS OIDC JWKS URI when `mode = "oidc"` (`RS256` only; SSRF-checked unless `webhooks.allow_private_urls = true`). |
| `oidc_tenant_claim` | `Option<String>` | `None` (runtime fallback: `"tenant_id"`) | JWT/OIDC claim carrying tenant ID. |
| `allow_public_streams` | `bool` | `true` | Set `false` for private playback requiring Bearer/API key or signed `?token=`. |
| `playback_signing_secret` | `Option<String>` | `None` | HMAC secret (`>= 32` bytes) for `?token=` playback tokens. |
| `playback_token_ttl_secs` | `u64` | `3600` | Default `?token=` validity in seconds. |

### `[security]` (`STREAM_SECURITY__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `protect_admin_routes` | `bool` | `true` | Enforces admin authentication on admin/storage/audit/diagnostics routes. |
| `admin_bootstrap_token` | `Option<String>` | `None` | Bootstrap secret accepted via `X-Admin-Token` or `Authorization: Bearer` when setting up initial RBAC keys. |
| `allow_unauthenticated_admin` | `bool` | `false` | **Dev only.** Required to bind non-loopback `host` with `protect_admin_routes = false` or no admin credentials. |
| `allow_unauthenticated_ingest` | `bool` | `false` | Explicit opt-in required if running `hardened = true` with `auth.mode = "disabled"`. |
| `allow_unmetered_hardened` | `bool` | `false` | Explicit opt-in required if running `hardened = true` with `server.rate_limit_rps = 0`. |
| `allow_plaintext_dev_secrets` | `bool` | `false` | **Dev only.** Permits `NoopDevCipher` when `STREAM_MASTER_KEY` is unset. |
| `hardened` | `bool` | `false` | **Recommended in production.** Fails startup (and rejects persisted DB `"disabled"` auth rows on reload) if `auth.mode = "disabled"` without `allow_unauthenticated_ingest = true`, if `rate_limit_rps = 0` without `allow_unmetered_hardened = true`, if wildcard `"*"` CORS is paired with auth, if admin routes are unauthenticated, or if plaintext dev secrets are enabled. |
| `admin_listen_addr` | `Option<String>` | `None` | Dedicated internal socket address (e.g. `"127.0.0.1:9090"`) serving `/admin` & `/v1/admin/*` routes. |
| `public_expose_admin` | `bool` | `true` | Set `false` together with `admin_listen_addr` so public traffic returns `404` on `/admin/*`, `/v1/admin/*`, `/v1/storage/*`, `/v1/audit/events`. |
| `embed_frame_ancestors` | `Vec<String>` | `[]` (`'self'`) | Allowed CSP `frame-ancestors` origins for `/watch/{id}` embeds. Overridable via `RuntimePolicy.security`. |
| `enable_hsts` | `bool` | `true` | Emits `Strict-Transport-Security` over HTTPS / `X-Forwarded-Proto: https`. |
| `hsts_max_age_secs` | `u64` | `31536000` | HSTS `max-age` directive in seconds. |
| `csp_extra_media_origins` | `Vec<String>` | `[]` | Extra origins added to CSP `media-src` and `connect-src`. |

### `[kms]` (`STREAM_KMS__*`)

External KMS / HSM envelope encryption for stored storage credentials & auth secrets (configure identically on `control-plane` and `playback` when using external KMS instead of `STREAM_MASTER_KEY`):

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `provider` | `String` | `"local"` | `"local"` (uses `STREAM_MASTER_KEY`), `"vault_transit"` (HashiCorp Vault Transit `/v1/{mount}/encrypt|decrypt/{key_id}`), or `"aws_kms_http"` (AWS KMS SigV4 `GenerateDataKey` / `Decrypt`). |
| `endpoint` | `Option<String>` | `None` | Base URL for Vault Transit (`https://vault.example.com`) or custom AWS KMS HTTP endpoint. SSRF-checked unless `allow_private_endpoints = true`. |
| `key_id` | `Option<String>` | `None` | Vault Transit key name or AWS KMS Key ID / ARN / alias (required for external KMS providers). |
| `vault_mount` | `String` | `"transit"` | Vault Transit secrets-engine mount path. |
| `vault_token` | `Option<String>` | `None` | Vault token (falls back to `VAULT_TOKEN` env var when unset; redacted in `Debug`). |
| `vault_namespace` | `Option<String>` | `None` | Optional Vault Enterprise / HCP Vault `X-Vault-Namespace` header. |
| `aws_region` | `Option<String>` | `None` | AWS region for `aws_kms_http` SigV4 signing (falls back to `AWS_REGION` / `us-east-1`). |
| `timeout_secs` | `u64` | `10` | HTTP request timeout in seconds (`> 0`). |
| `allow_private_endpoints` | `bool` | `false` | Allows private/loopback KMS URLs (for local Vault dev or mock KMS; cloud IMDS `169.254.169.254` remains blocked). |

### `[observability]` (`STREAM_OBSERVABILITY__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `metrics_enabled` | `bool` | `true` | Enables Prometheus exposition at `GET /metrics`. |
| `metrics_auth_token` | `Option<String>` | `None` | Optional Bearer token required on `GET /metrics`. |
| `otlp_endpoint` | `Option<String>` | `None` | OTLP/HTTP trace collector endpoint. |
| `service_name` | `String` | `"video-streaming-service"` | OTel `service.name` resource attribute. |
| `worker_metrics_listen_addr` | `Option<String>` | `None` | Optional metrics listener address when running in `--mode worker`. |
