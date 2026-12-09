# Declarative Manifest Reference (`streamstudio.io/v1alpha1` & `v1alpha2`)

> **Note:** For the latest canonical schema including `streamstudio.io/v1alpha2` (`TenantQuota`, `PlaybackPlane`, `DistributedTranscode`, `max_fps`), see [`usage-docs/06-declarative-manifests-and-streamctl.md`](../usage-docs/06-declarative-manifests-and-streamctl.md).

Cluster policies, worker dispatch, storage profiles, and per-tenant quotas outside compiled container images can be controlled via YAML/JSON manifests applied with `streamctl apply -f <path>` and previewed with `streamctl diff -f <path>`.

Manifests support `${ENV_VAR}` placeholder substitution at `streamctl` load time so plaintext credentials never need to live in Git.

---

## Resource Kinds

| `kind` | Scope | Purpose |
|---|---|---|
| `DeploymentManifest` | Full platform | Top-level composite schema combining compute, metadata store, queue, storage profiles, auth, media, retention, ABR, security, and observability. |
| `StorageProfile` | Object / local store | Adds or updates an S3, R2, MinIO, GCS, Azure Blob, or Local FS storage backend (zero restart). |
| `RuntimePolicy` | Cluster behavior | Hot-reloads auth/IdP, transcode ladder/encryption, 48h upload retention & deletion tuning, ABR player policy, HTTP security headers, and observability settings. |
| `DispatchPolicy` | Worker compute | Configures `embedded`, `kubernetes_job`, `ecs_task`, or `external_webhook` (`worker-http`) execution without restarting the control plane. |

All resources require:
```yaml
api_version: streamstudio.io/v1alpha1
kind: <Kind>
metadata:
  name: <non-empty-resource-name>
  environment: production # optional
  labels: {}              # optional string map
```

---

## 1. `StorageProfile` (`spec`)

| Field | Type / Default | Notes |
|---|---|---|
| `id` | `string` (required) | Stable profile identifier (referenced by `videos.storage_location`). |
| `tenant_id` | `string?` | Omit for global profile; set to scope strictly to one tenant. |
| `provider` | `s3 \| r2 \| gcs \| azblob \| local` | Vendor backend driver. |
| `bucket` | `string?` | Bucket/container name (required for non-`local`). |
| `endpoint` | `string?` | Custom HTTPS/HTTP endpoint (R2, MinIO, S3-compatible). |
| `region` | `string?` | Cloud region (`auto` for R2). |
| `account_id` | `string?` | Cloudflare account ID for R2 endpoint derivation. |
| `public_base_url` | `string?` | CDN origin (`https://cdn.example.com`) for `307` redirects / rewriting. |
| `upload_mode` | `direct_presigned \| proxy` | Client upload path (`multipart_presigned` also activates for non-`local`). |
| `edge_delivery` | `presigned \| public_url \| proxy` | Segment delivery mode. |
| `delete_raw_after_ready` | `bool` (`false`) | Delete source upload object after transcode commits `ready`. |
| `is_default_upload` | `bool` (`false`) | Marks profile as cluster/tenant default target. |
| `enabled` | `bool` (`true`) | Enables/disables selection for new uploads. |
| `access_key_id` / `secret_access_key` | `string?` | Write-only credentials encrypted via `STREAM_MASTER_KEY` and scrubbed on export. |
| `secret_ref` | `string?` | External secret reference marker (`kms://...` or `env://...`). |

---

## 2. `RuntimePolicy` (`spec`)

### `auth_idp`
| Field | Default | Description |
|---|---|---|
| `mode` | `"disabled"` | `"disabled"`, `"api_key"`, or `"jwt"`. (`admin_bootstrap_token` stays accepted on `:9090` even when `mode=api_key`). |
| `issuer` | `null` | Expected JWT `iss` claim. |
| `jwks_uri` | `null` | Remote OIDC JWKS URI for RS256/ES256 validation. |
| `audience` | `null` | Expected JWT `aud` claim. |
| `tenant_claim` | `"tenant_id"` | Claim key extracting tenant isolation ID. |

### `media_defaults`
| Field | Default | Description |
|---|---|---|
| `profiles` | `["360p","480p","720p","1080p"]` | Renditions generated unless overridden per upload. |
| `remux_if_compatible` | `false` | Stream-copy matching H.264/AAC inputs instead of re-encoding. |
| `encryption_mode` | `"none"` | `"none"` (clear CMAF HLS+DASH) or `"aes128"` (encrypted MPEG-TS HLS + `/encryption.key`). |
| `encode_preset` | `"veryfast"` | FFmpeg x264 preset. |
| `ffmpeg_threads` | `0` | Thread cap (`0` = auto). |
| `segment_duration_secs` | `4` | Target GOP-aligned segment length. |
| `gop_size` | `96` | Keyframe interval (must divide cleanly against FPS). |

### `retention`
| Field | Default | Description |
|---|---|---|
| `upload_retention_secs` | `172800` (48h) | Sliding TTL before abandoned upload chunks / multipart parts are reaped. |
| `enable_upload_resumption` | `true` | Resume matching `(tenant_id, sha256_fingerprint)` uploads from exact byte offset / committed parts. |
| `recommended_chunk_bytes` | `8388608` (8 MiB) | Default part/chunk size advertised to clients. |
| `deletion_batch_size` | `1000` | Max objects removed per purge batch. |
| `deletion_max_retries` | `12` | Max exponential-backoff retries in `VideoDeletionSubService`. |

### `abr_player`
| Field | Default | Description |
|---|---|---|
| `strategy` | `"youtube_balanced"` | `"youtube_balanced"`, `"aggressive_quality"`, or `"conservative_mobile"`. |
| `default_bandwidth_bps` | `8000000` (8 Mbps) | Initial bandwidth estimate before first large sample (and fallback when switching fast links). |
| `min_payload_sample_bytes` | `65536` (64 KB) | Minimum payload size required before feeding a sample into EWMA (prevents small init/audio handshake RTTs from downgrading to 360p). |
| `min_buffer_secs` | `8` | Minimum target buffer floor. |
| `max_buffer_secs` | `30` | Maximum buffer cap. |
| `direct_segment_uris` | `false` | When `true`, injects presigned segment/init URIs directly in HLS/DASH playlists so `hls.js` avoids `307` redirect TTFB inflation. |

Exposed dynamically to clients via `GET /v1/videos/{id}/abr-config` (cached 60s).

### `security`
| Field | Default | Description |
|---|---|---|
| `embed_frame_ancestors` | `[]` | Origins added to `CSP frame-ancestors` (empty enforces `X-Frame-Options: SAMEORIGIN` + `frame-ancestors 'self'`). |
| `enable_hsts` | `true` | Emits `Strict-Transport-Security: max-age=31536000; includeSubDomains` **only** on HTTPS/TLS requests (safe on HTTP dev). |
| `csp_extra_media_origins` | `[]` | Extra origins appended to dynamic `connect-src` / `media-src` alongside active `StorageProfile` endpoints & CDNs. |

### `observability`
| Field | Default | Description |
|---|---|---|
| `prometheus_enabled` | `true` | Toggle metrics scraping generation in blueprints. |
| `grafana_enabled` | `true` | Include Grafana stack in `streamctl blueprint observability`. |
| `scrape_interval` | `"15s"` | Prometheus scrape interval. |
| `worker_metrics_listen_addr` | `null` | Also configurable directly via env `STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR=0.0.0.0:9091`. |

---

## 3. `DispatchPolicy` (`spec`)

| Field | Default | Description |
|---|---|---|
| `topology` | `"embedded"` | `"embedded"`, `"ecs"`, `"eks"`, or `"remote_worker"`. |
| `worker_executor` | `"embedded"` | `"embedded"`, `"kubernetes_job"`, `"ecs_task"`, or `"external_webhook"`. |
| `accel` | `"auto"` | `"auto"`, `"cpu"`, `"nvenc"`, `"qsv"`, `"vaapi"`, `"videotoolbox"`. |
| `max_concurrent_jobs` | `2` | Max concurrent worker jobs/dispatches. |
| `min_free_staging_gb` | `1` | Disk watermark guarding local transcode staging. |
| `k8s_*` | `null` / empty | Namespace, endpoint, CA cert PEM, bearer secret ref, service account, secrets/configmaps/pull secrets, CPU/memory/ephemeral requests & limits, `node_selector`, `ttl_seconds_after_finished`. |
| `ecs_*` | `null` / empty | Cluster, task definition, region, launch type (`FARGATE`), subnets, security groups, `assign_public_ip`, task CPU/memory, ephemeral GiB. |
| `webhook_url` | `null` | Remote `--mode worker-http` endpoint (`.../invoke`). |
| `webhook_envelope_mode` | `null` | Envelope signing mode (e.g., `"signed_job_token"`). |
| `worker_image` | `null` | Worker container image reference used by K8s Job dispatcher. |

---

## 4. Environment Variable Reference (`STREAM_<SECTION>__<KEY>`)

Any setting in `stream.example.toml` can be supplied via environment variables:
- `STREAM_SERVER__MODE` (`all | api | worker | worker-once | worker-http`)
- `STREAM_SERVER__UPLOAD_EXPIRY_SECS` (default `172800` = 48 hours)
- `STREAM_DATABASE__URL`, `STREAM_DATABASE__MAX_CONNECTIONS` (API default `16`, worker default `4`), `STREAM_DATABASE__RETRY_MAX_ATTEMPTS`
- `STREAM_TRANSCODER__MAX_CONCURRENT_JOBS`, `STREAM_TRANSCODER__MIN_FREE_STAGING_BYTES`, `STREAM_TRANSCODER__STAGE_TIMEOUT_SECS`
- `STREAM_SECURITY__ADMIN_LISTEN_ADDR`, `STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN`, `STREAM_SECURITY__HARDENED`, `STREAM_SECURITY__ENABLE_HSTS`
- `STREAM_OBSERVABILITY__METRICS_ENABLED`, `STREAM_OBSERVABILITY__METRICS_AUTH_TOKEN`, `STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR`
