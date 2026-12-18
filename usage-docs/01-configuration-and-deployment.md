# 01 — Configuration, Environment Variables & Deployment Modes

Configuration is loaded in strict precedence order:
1. Built-in code defaults (`AppConfig::default()`)
2. TOML file (`--config <PATH>`, or `./stream.toml` in the working directory if present)
3. Environment variables prefixed with `STREAM_` using `__` as the nested section separator (e.g., `STREAM_SERVER__PORT=9090`, `STREAM_STORAGE__BACKEND=s3`)
4. Explicit CLI flags (`--mode`, `--otlp-endpoint`, etc.)

> **Production Warning — Read Before Deploying:** Pay special attention to §2 (`STREAM_MASTER_KEY` strict 32-byte decode format), §3 `[storage]` IAM Role vs static key rules (`multipart_presigned` requires static `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY`), and Container `ENTRYPOINT` flags (`--mode worker` without repeating `stream-worker`).

---

## 1. Binaries, CLI Flags & Container Images

Four deployment binaries exist alongside the monolithic `stream-server` entrypoint:
- **`stream-control-plane`**: Control Plane API, `/admin/` UI, Studio `/`, `/v1/internal/workers/*`, DB migrations (`PG_MIGRATOR`), and leader maintenance (`--config`, `--web-dir`, `--otlp-endpoint`, `--healthcheck`). Excludes `/streams/*` (including `/streams/*/encryption.key`).
- **`stream-playback`**: Lean edge streaming plane (`/streams/*` including `/streams/{id}/encryption.key`, `/watch/*`, `/v1/videos/{id}/abr-config`) with zero FFmpeg or DB migrations (`--config`, `--otlp-endpoint`, `--healthcheck`). Excludes upload/CRUD, `/admin/*`, and `/v1/internal/workers/*`.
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
| `all` | HTTP API + Playback + Admin UI + embedded worker loop | Single-node deployments, local testing, small instances. |
| `api` | Control Plane HTTP only (+ background stale unclaimed job dispatch watchdog every 30s) | Auto-scaled web/API pods delegating transcoding to ECS, Kubernetes, Lambda/Webhook, or remote worker nodes. |
| `worker` | Long-running queue polling worker + optional worker Prometheus metrics listener | Auto-scaled EC2/VM/container GPU/CPU worker fleets. |
| `worker-once` | Claims and processes one job (`--claim-next` or `--job-id`) then exits | Serverless containers (AWS ECS `RunTask`, Kubernetes `Job`, Cloud Run Jobs). |
| `worker-http` | Stateless HTTP serverless worker listener (`POST /invoke` with `SignedExecutionEnvelope`) | Event-driven HTTP worker invocations behind internal dispatch bridges. |

#### 4-Target Multi-Arch Container Packaging (`Dockerfile` & `docker-compose.production.yml`)
The repository [`Dockerfile`](../Dockerfile) pins base images by `@sha256:` digest and builds 4 non-root (`10001:10001`) runtime targets. Each target defines an `ENTRYPOINT` (`["stream-control-plane"]`, `["stream-playback"]`, `["stream-worker"]`, `["stream-server"]`):

- `control-plane`: `stream-control-plane` + `streamctl` + `/app/web/` (`CMD ["--mode", ...]`, built-in `HEALTHCHECK ["stream-control-plane", "--healthcheck"]`; zero `ffmpeg` / `packager`).
- `playback`: `stream-playback` edge delivery plane (`HEALTHCHECK ["stream-playback", "--healthcheck"]`; zero `ffmpeg` / `web/`).
- `worker`: `stream-worker` + `ffmpeg` + `ffprobe` + Shaka `packager` (`HEALTHCHECK NONE`).
  - **Container `command` Trap:** Because the image already sets `ENTRYPOINT ["stream-worker"]`, ECS/Kubernetes `command` / `args` MUST pass **only flags** such as `["--mode", "worker"]` or `["--mode", "worker-once", "--claim-next"]`. Passing `["stream-worker", "--mode", "worker"]` fails immediately with `error: unexpected argument 'stream-worker' found`.
- `all-in-one`: unified `stream-server` + `streamctl` + `/app/web/` + media toolchain (`HEALTHCHECK ["stream-server", "--healthcheck"]`).

[`docker-compose.production.yml`](../docker-compose.production.yml) runs the full 3-plane PostgreSQL stack with `read_only: true`, `cap_drop: [ALL]`, `no-new-privileges:true`, `10001:10001` non-root UID/GID, bounded `/tmp` `tmpfs` mounts, a disk-backed `worker_tmp` `/data/tmp` volume, and shared `STREAM_MASTER_KEY` or `[kms]` settings forwarded identically to both `control-plane` and `playback`.

#### Prebuilt Images (GitHub Container Registry & AWS CodeBuild / ECR)
- **GitHub Container Registry (GHCR):**
  - `ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main` (or `:latest`, `:sha-<commit>`)
  - `ghcr.io/ayushkumar0602/video-streaming-service-playback:main` (or `:latest`, `:sha-<commit>`)
  - `ghcr.io/ayushkumar0602/video-streaming-service-worker:main` (or `:latest`, `:sha-<commit>`)
  - `ghcr.io/ayushkumar0602/video-streaming-service-all-in-one:main` (or `:latest`, `:sha-<commit>`)
- **AWS CodeBuild & Amazon ECR ([`buildspec.yml`](../buildspec.yml)):**
  - CodeBuild project `video-streaming-service-images` (`us-east-1`, `aws/codebuild/standard:7.0`, `privilegedMode: true`) builds all 4 targets from [`Dockerfile`](../Dockerfile) and pushes to `735235877772.dkr.ecr.us-east-1.amazonaws.com/video-streaming-service:<target>-latest`.

---

## 2. Standalone Environment Variables (Outside `STREAM_*__`)

| Variable | Required? | Exact Format / Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `STREAM_MASTER_KEY` | **Required in production** (unless `kms.provider != "local"` or dev plaintext) | **Exact 64 hex chars** OR **standard base64 encoding of 32 bytes (44 chars ending with `=`)**. | AEAD AES-256-GCM key encrypting/decrypting stored S3/R2/Auth secrets and deriving AES-128 media content keys. |
| `STREAM_MASTER_KEY_ID` | Optional | Arbitrary label (default `"env-master-v1"`) | Key identifier tagged on encrypted secret envelopes. |
| `STREAM_WORKER_CONTROL_TOKEN` | Conditional | `>= 32` bytes (`MIN_HMAC_SECRET_BYTES`) | Shared Bearer token authenticating DB-less remote workers on `/v1/internal/workers/*`. **Cannot** fall back to `[webhooks].secret` or `[auth].jwt_hs256_secret`. |
| `STREAM_DISPATCH_WEBHOOK_SECRET` | Optional | `>= 32` bytes (`>= 32` enforced) | Signs outgoing dispatch webhooks (`SignedExecutionEnvelope`), authenticates `--mode worker-http` `/invoke`, and validates `worker-control` requests. |
| `STREAM_CONTROL_PLANE_URL` | Optional (`stream-worker` HTTP mode) | Valid `http://` or `https://` base URL | When set, `stream-worker` uses `HttpWorkerControlClient` over HTTPS instead of requiring `STREAM_DATABASE__URL` or `STREAM_MASTER_KEY`. |
| `STREAM_WORKER__EXECUTOR_KIND` | Optional | e.g. `"ecs-fargate-cpu"`, `"gpu-nvenc"` | Label surfaced in `/v1/admin/workers` (defaults to `"worker-once"`, `"remote_http"`, or `"embedded"`). |
| `AWS_ACCESS_KEY_ID` / `S3_ACCESS_KEY_ID` | Conditional (`storage.backend = "s3"`) | AWS Access Key ID | Used by OpenDAL S3 operator AND **required** if using native S3 `multipart_presigned` uploads at startup (`S3MultipartSigner`). See §3 `[storage]`. |
| `AWS_SECRET_ACCESS_KEY` / `S3_SECRET_ACCESS_KEY` | Conditional (`storage.backend = "s3"`) | AWS Secret Access Key | Paired with `AWS_ACCESS_KEY_ID` / `S3_ACCESS_KEY_ID`. |
| `AWS_SESSION_TOKEN` | Optional | STS session token | Temporary STS session token for AWS credentials. |
| `VAAPI_DEVICE` | Optional (`transcoder.accel = "vaapi"`) | e.g. `/dev/dri/renderD128` | Linux render node path for VAAPI hardware decode/encode. |

### `STREAM_MASTER_KEY` Exact Validation Rules (`LocalAesGcmCipher`)
The parser checks in strict order:
1. If `trimmed.len() == 64` and every character is ASCII hex (`0-9a-fA-F`), decode as hex (`32` bytes).
2. Otherwise decode with **standard Base64** (`A-Za-z0-9+/=`) and require **exact 32 decoded bytes**.
- **Common Mistake:** Supplying a random 64-character alphanumeric password (`[A-Za-z0-9]{64}`) decodes via Base64 to **48 bytes** and **crashes startup** with:
  `validation error: master key must decode to exactly 32 bytes (got 48)`.
- **Safe Generation Commands:**
  ```bash
  # Option 1: 64-char hex (recommended)
  export STREAM_MASTER_KEY="$(openssl rand -hex 32)"

  # Option 2: 44-char base64 of 32 random bytes
  export STREAM_MASTER_KEY="$(openssl rand -base64 32)"
  ```

---

## 3. TOML Sections, Nested `STREAM_*__*` Env Vars & Complete Examples

### Complete Production `ENV` Matrix (3-Plane AWS ECS / Kubernetes Split)

#### A. Control Plane (`stream-control-plane`)
```bash
export STREAM_SERVER__HOST="0.0.0.0"
export STREAM_SERVER__PORT="8080"
export STREAM_SERVER__CORS_ALLOWED_ORIGINS="https://app.example.com"
export STREAM_SERVER__RATE_LIMIT_RPS="60"
export STREAM_SERVER__RATE_LIMIT_BURST="120"
export STREAM_SERVER__STREAMS_RATE_LIMIT_RPS="200"
export STREAM_SERVER__STREAMS_RATE_LIMIT_BURST="600"
export STREAM_DATABASE__URL="postgres://stream_admin:SECRET@pg.internal:5432/video_streaming?sslmode=require"
export STREAM_STORAGE__BACKEND="s3"
export STREAM_STORAGE__S3_BUCKET="prod-media-bucket"
export STREAM_STORAGE__S3_REGION="us-east-1"
export STREAM_STORAGE__EDGE_SIGNING_MODE="presigned_get"
export STREAM_STORAGE__DELETE_RAW_AFTER_READY="true"
export STREAM_STORAGE__SIGNED_URL_TTL_SECS="300"
export STREAM_AUTH__MODE="oidc"
export STREAM_AUTH__OIDC_JWKS_URI="https://cognito-idp.us-east-1.amazonaws.com/us-east-1_XXXX/.well-known/jwks.json"
export STREAM_AUTH__JWT_ISSUER="https://cognito-idp.us-east-1.amazonaws.com/us-east-1_XXXX"
export STREAM_AUTH__JWT_AUDIENCE="YOUR_CLIENT_ID"
export STREAM_AUTH__OIDC_TENANT_CLAIM="custom:tenant_id"
export STREAM_AUTH__ALLOW_PUBLIC_STREAMS="false"
export STREAM_AUTH__PLAYBACK_SIGNING_SECRET="$(openssl rand -hex 32)"
export STREAM_AUTH__PLAYBACK_TOKEN_TTL_SECS="3600"
export STREAM_SECURITY__HARDENED="true"
export STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN="false"
export STREAM_SECURITY__ADMIN_LISTEN_ADDR="0.0.0.0:9090"
export STREAM_SECURITY__PROTECT_ADMIN_ROUTES="true"
export STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN="$(openssl rand -hex 32)"
export STREAM_MASTER_KEY="$(openssl rand -hex 32)"
export STREAM_WORKER_CONTROL_TOKEN="$(openssl rand -hex 32)"
```

#### B. Playback Plane (`stream-playback`)
Notice `stream-playback` **must receive the exact same** `STREAM_DATABASE__URL`, `STREAM_STORAGE__*`, `STREAM_AUTH__*`, `STREAM_MASTER_KEY` (or `[kms]`), and `STREAM_AUTH__PLAYBACK_SIGNING_SECRET` as `stream-control-plane` so it verifies tokens and signs S3/CDN URLs identically:
```bash
export STREAM_SERVER__HOST="0.0.0.0"
export STREAM_SERVER__PORT="8080"
export STREAM_SERVER__CORS_ALLOWED_ORIGINS="https://app.example.com"
export STREAM_SERVER__RATE_LIMIT_RPS="60"
export STREAM_SERVER__STREAMS_RATE_LIMIT_RPS="200"
export STREAM_SERVER__STREAMS_RATE_LIMIT_BURST="600"
export STREAM_DATABASE__URL="postgres://stream_admin:SECRET@pg.internal:5432/video_streaming?sslmode=require"
export STREAM_STORAGE__BACKEND="s3"
export STREAM_STORAGE__S3_BUCKET="prod-media-bucket"
export STREAM_STORAGE__S3_REGION="us-east-1"
export STREAM_STORAGE__EDGE_SIGNING_MODE="presigned_get"
export STREAM_STORAGE__SIGNED_URL_TTL_SECS="300"
export STREAM_AUTH__MODE="oidc"
export STREAM_AUTH__OIDC_JWKS_URI="https://cognito-idp.us-east-1.amazonaws.com/us-east-1_XXXX/.well-known/jwks.json"
export STREAM_AUTH__JWT_ISSUER="https://cognito-idp.us-east-1.amazonaws.com/us-east-1_XXXX"
export STREAM_AUTH__JWT_AUDIENCE="YOUR_CLIENT_ID"
export STREAM_AUTH__OIDC_TENANT_CLAIM="custom:tenant_id"
export STREAM_AUTH__ALLOW_PUBLIC_STREAMS="false"
export STREAM_AUTH__PLAYBACK_SIGNING_SECRET="<SAME_AS_CONTROL_PLANE>"
export STREAM_SECURITY__HARDENED="true"
export STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN="false"
export STREAM_MASTER_KEY="<SAME_AS_CONTROL_PLANE>"
```

#### C. Remote Worker Plane (`stream-worker --mode worker`)
Zero DB URL, zero `STREAM_MASTER_KEY`, zero S3 credentials required:
```bash
export STREAM_CONTROL_PLANE_URL="https://cp.example.com"
export STREAM_WORKER_CONTROL_TOKEN="<SAME_AS_CONTROL_PLANE>"
export STREAM_WORKER__EXECUTOR_KIND="ecs-fargate-cpu"
export STREAM_TRANSCODER__MAX_CONCURRENT_JOBS="2"
# Optional: cap HTTP source/intermediate download size (default 64 GiB = 68719476736 bytes).
# Even if source_size is omitted by upstream storage, workers enforce a staging disk floor derived from min_free_staging_bytes.
export STREAM_WORKER__MAX_DOWNLOAD_BYTES="68719476736"
```

---

### `[server]` (`STREAM_SERVER__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `host` | `String` | `"0.0.0.0"` | Bind IP address. Non-loopback requires `allow_unauthenticated_admin = true` if `protect_admin_routes = false` or no admin credentials are configured (`auth.mode = "disabled"` without `admin_bootstrap_token`). |
| `port` | `u16` | `8080` | Must be `> 0`. |
| `mode` | `String` | `"all"` | `"all"`, `"api"`, `"worker"`, `"worker-once"`, `"worker-http"`. |
| `cors_allowed_origins` | `Vec<String>` (or comma-sep string) | `["*"]` | Wildcard `"*"` is **rejected** at boot when `security.hardened = true` and `auth.mode != "disabled"`. Example env: `STREAM_SERVER__CORS_ALLOWED_ORIGINS="https://app.example.com,http://localhost:5173"`. |
| `max_upload_bytes` | `u64` | `5368709120` (5 GiB) | Max raw upload size (`tus-max-size`). |
| `chunk_idle_timeout_secs` | `u64` | `30` | Must be `> 0`. |
| `upload_expiry_secs` | `u64` | `172800` (48h) | Incomplete upload session lifetime before reaper cleanup. Overridable live by `retention.upload_retention_secs`. |
| `enable_upload_resumption` | `bool` | `true` | Allows client resumption across retries via `upload_fingerprint`. |
| `rate_limit_rps` | `u32` | `0` (`disabled`) | Control-plane token bucket RPS per tenant/client IP (`0` disables; **must be `> 0`** when `hardened = true` unless `allow_unmetered_hardened = true`). |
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
| `edge_hmac_secret` | `Option<String>` | `None` | Required (`>= 32` bytes, `MIN_HMAC_SECRET_BYTES`) when `edge_signing_mode = "cloudflare_hmac"`. |
| `cloudfront_key_pair_id` | `Option<String>` | `None` | Required when `edge_signing_mode` is `"cloudfront_signed_url"` or `"cloudfront_prefix"`. |
| `cloudfront_private_key_pem` | `Option<String>` | `None` | PKCS#1 or PKCS#8 RSA private key PEM for CloudFront canned/prefix signing. |
| `allow_private_endpoints` | `bool` | `false` | Allows private/loopback S3/CDN endpoints (for MinIO/localstack). Keep `false` in multi-tenant production. |

> **Important S3 Credentials Nuance (`presigned` vs `multipart_presigned`):**
> - OpenDAL S3 (used for object read/write and single-`PUT` **`presigned`** uploads up to **5 GiB**, plus **`presigned_get`** downloads) works natively with **IAM Task Roles / EC2 IMDSv2 / EKS IRSA** without setting `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`.
> - However, the native S3 **`multipart_presigned`** signer (`build_s3_multipart_from_config`) checks `AWS_ACCESS_KEY_ID` (or `S3_ACCESS_KEY_ID`) + `AWS_SECRET_ACCESS_KEY` (or `S3_SECRET_ACCESS_KEY`) in env vars, OR a saved S3/R2 `StorageProfile`. If only an IAM Role is attached without static keys, `POST /v1/videos` with `upload_strategy: "multipart_presigned"` silently falls back to `upload_method: "tus"`! Use `upload_strategy: "presigned"` for browser-direct S3 uploads up to 5 GiB under IAM roles, or configure an S3/R2 StorageProfile / IAM user keys for multipart uploads.

### `[database]` (`STREAM_DATABASE__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `url` | `String` | `"sqlite://./data/stream.db?mode=rwc"` | Supports `sqlite://...` or PostgreSQL `postgres://...` / `postgresql://...` (append `?sslmode=require` on RDS/managed Postgres). |
| `max_connections` | `u32` | `16` | API/All DB connection pool cap. |
| `worker_max_connections` | `Option<u32>` | `None` (uses compact pool) | Dedicated pool cap for `worker` / `worker-once` / `worker-http` modes. |
| `acquire_timeout_secs` | `u64` | `5` | Pool checkout timeout. Note: `stream-control-plane` and `stream-playback` exit on startup if DB pool acquisition times out across initial retries; increase (e.g. `10`–`15`) for cross-region RDS connections over VPC peering. |
| `statement_timeout_secs` | `u64` | `30` | PostgreSQL per-statement timeout. |
| `connect_retry_max_wait_secs` | `u64` | `30` | Startup exponential backoff ceiling when DB is warming up. |

### `[transcoder]` (`STREAM_TRANSCODER__*`)

Note: Most pipeline fields can be overridden live without restart via `RuntimePolicy` (`media_defaults`) or Admin UI (`Compute & Pipeline`).

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `accel` | `String` | `"auto"` | `"auto"`, `"videotoolbox"`, `"nvenc"`, `"qsv"`, `"vaapi"`, `"cpu"`. Probes device/filter support at runtime (`scale_cuda`/`scale_qsv`/`scale_vaapi` zero-copy when supported) and falls back cleanly to CPU `libx264`. |
| `packager` | `String` | `"auto"` | `"auto"` (Shaka if available else FFmpeg), `"shaka"`, `"ffmpeg"`. |
| `packaging_layout` | `String` | `"single_file"` | `"single_file"` (VOD byte-range `.mp4`) or `"multi_segment"` (`.m4s` chunk files). |
| `max_concurrent_jobs` | `usize` | `2` | Per-worker concurrency semaphore limit (`STREAM_TRANSCODER__MAX_CONCURRENT_JOBS`). To process `N` videos simultaneously across a pool, scale worker task count `>= ceil(N / max_concurrent_jobs)`. |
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
| `allow_private_urls` | `bool` | `false` | Allows private/loopback webhook destinations (and private OIDC JWKS URLs). Keep `false` in production. |

### `[auth]` (`STREAM_AUTH__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `mode` | `String` | `"disabled"` | `"disabled"`, `"api_key"`, `"jwt"`, `"oidc"`. Hot-reloadable via DB/UI. |
| `api_keys` | `Vec<{key, tenant_id, roles}>` | `[]` | Static API keys; dynamic revocable keys live in DB via `/v1/admin/auth/keys`. |
| `jwt_hs256_secret` | `Option<String>` | `None` | `>= 32` bytes when `mode = "jwt"`. |
| `jwt_issuer` | `Option<String>` | `None` | Expected JWT `iss` claim. |
| `jwt_audience` | `Option<String>` | `None` | Expected JWT `aud` claim. |
| `oidc_jwks_uri` | `Option<String>` | `None` | HTTPS OIDC JWKS URI when `mode = "oidc"` (`RS256` only; SSRF-checked unless `webhooks.allow_private_urls = true` or loopback). |
| `oidc_tenant_claim` | `Option<String>` | `None` (runtime fallback: `"tenant_id"`) | JWT/OIDC claim carrying tenant ID (e.g. `"custom:tenant_id"` for Amazon Cognito ID tokens). |
| `allow_public_streams` | `bool` | `true` | Set `false` for private playback requiring Bearer/API key or signed `?token=`. |
| `playback_signing_secret` | `Option<String>` | `None` | HMAC secret (`>= 32` bytes) for `?token=` and `stream_pb` cookie playback tokens. |
| `playback_token_ttl_secs` | `u64` | `3600` | Default `?token=` validity in seconds. |

### `[security]` (`STREAM_SECURITY__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `protect_admin_routes` | `bool` | `true` | Enforces admin authentication on admin/storage/audit/diagnostics routes. |
| `admin_bootstrap_token` | `Option<String>` | `None` | Bootstrap secret accepted via `X-Admin-Token` or `Authorization: Bearer` authenticating as `bootstrap-admin` (`roles: ["admin"]`). |
| `allow_unauthenticated_admin` | `bool` | `false` | **Dev only.** Required to bind non-loopback `host` with `protect_admin_routes = false` or no admin credentials. |
| `allow_unauthenticated_ingest` | `bool` | `false` | Explicit opt-in required if running `hardened = true` with `auth.mode = "disabled"`. |
| `allow_unmetered_hardened` | `bool` | `false` | Explicit opt-in required if running `hardened = true` with `server.rate_limit_rps = 0`. |
| `allow_plaintext_dev_secrets` | `bool` | `false` | **Dev only.** Permits `NoopDevCipher` when `STREAM_MASTER_KEY` is unset. |
| `hardened` | `bool` | `false` | **Recommended in production.** Fails startup (and rejects persisted DB `"disabled"` auth rows on reload) if `public_expose_admin` is not `false`, `database.url` Postgres lacks `?sslmode=require|verify-ca|verify-full`, `redis_streams` allows private endpoints or lacks TLS, `auth.mode = "disabled"` without `allow_unauthenticated_ingest = true`, `rate_limit_rps = 0` without `allow_unmetered_hardened = true`, wildcard `"*"` CORS is paired with auth, admin routes lack auth, or plaintext dev secrets are enabled. |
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
| `endpoint` | `Option<String>` | `None` | Base URL for Vault Transit (`https://vault.example.com`) or custom AWS KMS HTTP endpoint (`https://kms.us-east-1.amazonaws.com` when omitted). SSRF-checked unless `allow_private_endpoints = true`. |
| `key_id` | `Option<String>` | `None` | Vault Transit key name or AWS KMS Key ID / ARN / alias (required for external KMS providers). |
| `vault_mount` | `String` | `"transit"` | Vault Transit secrets-engine mount path. |
| `vault_token` | `Option<String>` | `None` | Vault token (falls back to `VAULT_TOKEN` env var when unset; redacted in `Debug`). |
| `vault_namespace` | `Option<String>` | `None` | Optional Vault Enterprise / HCP Vault `X-Vault-Namespace` header. |
| `aws_region` | `Option<String>` | `None` | AWS region for `aws_kms_http` SigV4 signing (falls back to `AWS_REGION` / `us-east-1`). |
| `timeout_secs` | `u64` | `10` | HTTP request timeout in seconds (`> 0`). |
| `allow_private_endpoints` | `bool` | `false` | Allows private/loopback KMS URLs (for local Vault dev or mock KMS; cloud IMDS `169.254.169.254` remains blocked). |

```toml
# Example AWS KMS envelope config (control-plane & playback)
[kms]
provider = "aws_kms_http"
key_id = "alias/vss-prod-key"
aws_region = "us-east-1"
timeout_secs = 10
```

### `[observability]` (`STREAM_OBSERVABILITY__*`)

| Key | Type | Default | Constraints / Notes |
| :--- | :--- | :--- | :--- |
| `metrics_enabled` | `bool` | `true` | Enables Prometheus exposition at `GET /metrics`. |
| `metrics_auth_token` | `Option<String>` | `None` | Optional Bearer token required on `GET /metrics`. |
| `otlp_endpoint` | `Option<String>` | `None` | OTLP/HTTP trace collector endpoint. |
| `service_name` | `String` | `"video-streaming-service"` | OTel `service.name` resource attribute. |
| `worker_metrics_listen_addr` | `Option<String>` | `None` | Optional metrics listener address when running in `--mode worker`. |
