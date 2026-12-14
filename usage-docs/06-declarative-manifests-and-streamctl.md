# 06 — Declarative Manifests, GitOps API & `streamctl` CLI Reference

Platform policies, worker executors, storage attachments, per-tenant quotas, playback-plane security, and distributed transcoding settings can be managed declaratively via YAML/JSON manifests (`api_version: streamstudio.io/v1alpha1` or additive `streamstudio.io/v1alpha2`) using either HTTP APIs or `streamctl`.

---

## 1. Declarative Resource Kinds (`streamstudio.io/v1alpha1` & `streamstudio.io/v1alpha2`)

Supported `kind` values (combinable in multi-document `---` YAML streams):
1. `DeploymentManifest` — Full desired cluster state snapshot (persisted as immutable revision history + updates runtime policy, storage profiles, and optional `v1alpha2` `playback_plane`, `distributed_transcode`, and `quotas`). Applying an older `v1alpha1` manifest performs a **non-destructive merge** (unset `quotas` / `playback_plane` / `distributed_transcode` fields are preserved rather than wiped).
2. `RuntimePolicy` — Live hot-reloadable policy (`auth_idp`, `media_defaults`, `abr_player`, `edge_delivery`, `retention`, `security`, `observability`, plus optional `v1alpha2` `playback_plane` and `distributed_transcode`).
3. `DispatchPolicy` — Worker topology & compute dispatch settings (`ComputeAttachmentSpec`).
4. `StorageProfile` — Single external/BYOS storage profile (`StorageProfileManifestSpec`).
5. `TenantQuota` (`streamstudio.io/v1alpha2`) — Per-tenant or `"*"` global default admission & media ceilings (`max_storage_bytes`, `max_concurrent_uploads`, `max_active_jobs`, `max_video_duration_secs`, `max_source_pixels`).

### Complete Annotated Multi-Resource YAML Example

```yaml
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: dispatch-policy
spec:
  # Optional defaults: topology="embedded", worker_executor="embedded", accel="auto",
  # max_concurrent_jobs=2, min_free_staging_gb=1
  topology: ecs                         # embedded | ecs | eks | remote_worker
  worker_executor: ecs_task             # embedded | kubernetes_job | ecs_task | external_webhook
  accel: auto                           # auto | cpu | nvenc | videotoolbox | vaapi | qsv
  max_concurrent_jobs: 4
  min_free_staging_gb: 2
  worker_image: ghcr.io/org/stream-worker:v1
  # Optional ECS parameters (required for ecs_task):
  ecs_cluster: prod-media-cluster
  ecs_task_definition: stream-worker:12
  ecs_region: ap-south-1
  ecs_launch_type: FARGATE              # Optional (default FARGATE)
  ecs_subnets: ["subnet-aaa", "subnet-bbb"]
  ecs_security_groups: ["sg-12345"]
  ecs_assign_public_ip: false
  ecs_task_cpu: "2048"                  # Optional
  ecs_task_memory: "4096"               # Optional
  ecs_ephemeral_storage_gib: 30         # Optional (21..=200)
  # Optional Kubernetes Job parameters (when worker_executor="kubernetes_job"):
  # k8s_namespace: media-workers
  # k8s_api_endpoint: https://k8s.example.com
  # k8s_service_account: stream-worker
  # k8s_env_from_secrets: ["stream-secrets"]
  # k8s_env_from_configmaps: ["stream-config"]
  # k8s_image_pull_secrets: []
  # k8s_cpu_request: "1000m"
  # k8s_cpu_limit: "4000m"
  # k8s_memory_request: "1Gi"
  # k8s_memory_limit: "4Gi"
  # k8s_scratch_size_limit: "20Gi"
  # k8s_node_selector: { workload: video }
  # k8s_ttl_seconds_after_finished: 300
  # Optional External HTTP Webhook bridge parameters:
  # webhook_url: https://dispatch-bridge.internal/jobs
  # webhook_envelope_mode: signed_execution_envelope
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: runtime-policy
spec:
  auth_idp:
    mode: api_key                       # disabled | api_key | jwt | oidc
    issuer: null                        # Optional
    jwks_uri: null                      # Optional (HTTPS required when oidc)
    audience: null                      # Optional
    tenant_claim: tenant_id             # Optional (default: "tenant_id")
  media_defaults:
    profiles: ["360p", "480p", "720p", "1080p", "1440p", "2160p"] # >= 1 valid profile
    remux_if_compatible: true           # Optional (default false)
    encryption_mode: aes128             # none | aes128
    encode_preset: veryfast             # ultrafast | superfast | veryfast | faster | fast | medium | slow | slower | veryslow (mapped internally to NVENC p1..p7; raw p1..p7 is rejected in TOML/YAML)
    ffmpeg_threads: 0                   # Optional (0 = auto)
    max_fps: null                       # Optional: 1..=240 fps cap (null preserves source clamped 15..=60)
    segment_duration_secs: 4            # Optional (default 4)
    gop_size: 96                        # Optional (default 96)
    distributed_chunking: false         # Optional: multi-worker GOP split -> parallel chunk -> stitch
    distributed_split_min_secs: 300     # Optional: min video duration (s) before distributed chunking activates
  abr_player:
    strategy: youtube_balanced          # Optional (default "youtube_balanced")
    default_bandwidth_bps: 8000000      # 50000..=500000000 (default 8000000)
    min_payload_sample_bytes: 65536     # Optional (default 65536)
    min_buffer_secs: 8                  # <= max_buffer_secs (default 8)
    max_buffer_secs: 30                 # Optional (default 30)
    direct_segment_uris: false          # true = zero-hop signed playlists; false = strict 307/proxy (overridden to !suppress when playback_plane.suppress_unsigned_direct_urls is set)
  edge_delivery:
    edge_signing_mode: cloudfront_prefix # Optional: auto|cloudfront_prefix|cloudfront_signed_url|cloudflare_hmac|presigned_get|none
    signed_url_ttl_secs: 300            # 15..=3600 (default 300)
    cloudfront_prefix_bucket_secs: 60   # 0..=600 (default 60)
    redirect_segments_to_public_url: true # Optional: fallback 307 toggle
  retention:
    upload_retention_secs: 172800       # Default 172800 (48h)
    enable_upload_resumption: true      # Default true
    recommended_chunk_bytes: 8388608    # Default 8 MiB
    deletion_batch_size: 1000           # Default 1000
    deletion_max_retries: 12            # Default 12
  security:
    embed_frame_ancestors: ["https://app.example.com"] # Default [] ('self')
    enable_hsts: true                   # Default true
    csp_extra_media_origins: ["https://cdn.example.com"] # Default []
  observability:
    prometheus_enabled: true            # Default true
    grafana_enabled: true               # Default true
    scrape_interval: "15s"              # Default "15s"
    worker_metrics_listen_addr: null    # Optional
  # Optional streamstudio.io/v1alpha2 additive blocks:
  playback_plane:
    auth_mode: jwt                      # Optional: overrides auth_idp.mode (disabled | api_key | jwt | oidc)
    cookie_enabled: true                # Optional: POST /v1/videos/{id}/playback-session signed cookie toggle
    suppress_unsigned_direct_urls: true # Optional: overrides abr_player.direct_segment_uris = !suppress (true sets direct_segment_uris: false)
    streams_rate_limit_rps: 200         # Optional: startup [server] config on stream-playback drives live limiter; manifest edit validates bounds & warns restart required
    streams_rate_limit_burst: 600       # Optional: > 0 when streams_rate_limit_rps > 0 (validated here; requires stream-playback restart to apply)
  distributed_transcode:
    enabled: true                       # Optional: enables split -> parallel chunk -> stitch DAG
    split_min_secs: 300                 # Optional: >= 1s threshold
---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: tenant-acme-quota
spec:
  tenant_id: acme                       # "*" for global fallback default
  max_storage_bytes: 107374182400       # 100 GiB
  max_concurrent_uploads: 20
  max_active_jobs: 10
  max_video_duration_secs: 7200
  max_source_pixels: 8294400            # Up to 3840x2160 (4K)
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: prod-r2
spec:
  id: prod-r2
  tenant_id: null                       # Optional tenant scope
  provider: r2                          # r2 | s3 | gcs | azblob | local
  bucket: prod-media-bucket
  account_id: 0123456789abcdef0123456789abcdef
  endpoint: https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com
  region: auto
  public_base_url: https://cdn.example.com
  upload_mode: multipart_presigned      # Optional: direct_presigned | multipart_presigned | proxy
  edge_delivery: public_url             # Optional: auto | public_url | presigned | proxy
  signed_url_ttl_secs: 180              # Optional: 15..=3600
  delete_raw_after_ready: true
  is_default_upload: true
  enabled: true
  # On existing profiles omit credentials & set secret_ref; provide write-only keys on initial create:
  secret_ref: secret://profile/prod-r2
```

### Secret Redaction Rules
- Exports (`GET /v1/admin/manifest`) **never expose plaintext credentials**: `access_key_id` and `secret_access_key` are omitted, replaced cleanly with `secret_ref: "secret://profile/<id>"`.
- `POST /v1/admin/manifest/dry-run`, `POST /v1/admin/manifest/apply`, and `POST /v1/admin/manifests/batch` allow updating existing storage profiles **without** resupplying secrets when `secret_ref` is present.

---

## 2. Manifest & Blueprint HTTP Endpoints

| Method & Path | Query Params | Purpose |
| :--- | :--- | :--- |
| `GET /v1/admin/manifest` | `?format=yaml\|json` (or `Accept` header) | Exports live effective redacted `DeploymentManifest` (includes current dispatch, runtime policy, and storage profiles). |
| `GET /v1/admin/manifest/revisions` | — | Lists up to 50 immutable `DeploymentManifest` revision history entries. |
| `POST /v1/admin/manifest/dry-run` | — | Validates & previews checksum + diff without modifying DB/state. |
| `POST /v1/admin/manifest/apply` | — | Applies single `DeploymentManifest`, probes storage, updates runtime policy & saves active revision. |
| `POST /v1/admin/manifests/batch` | `?dry_run=bool&prune=bool&force_prune=bool` | Atomically validates & applies multi-document YAML/JSON stream with compensation rollback on failure. `prune=true` removes global profiles absent from manifest (`409` if active videos exist unless `force_prune=true`). |
| `POST /v1/admin/manifest/rollback/{version}` | — | Promotes historical manifest revision back to active & broadcasts runtime update. |
| `GET /v1/admin/runtime-policy` | — | Returns redacted live `RuntimePolicySnapshot`. |
| `GET /v1/admin/blueprints/{target}` | `?db=&topology=&worker_mode=&api_image=&playback_image=&worker_image=&format=raw\|json` | Generates zero-secret deployment artifacts for legacy targets (`env`, `docker-compose`, `k8s-scaledjob`, `ecs-fargate`, `systemd`) and 3-plane targets (`three-plane-ecs`, `three-plane-eks`, `three-plane-compose`, `external-custom-worker`). |

---

## 3. `streamctl` CLI Complete Reference

### Global Options & Environment Variables
| Flag | Env Var | Default | Description |
| :--- | :--- | :--- | :--- |
| `--config <PATH>` | `STREAMCTL_CONFIG` | XDG / `~/.config/streamctl/config.toml` | CLI config path (`0600` file permissions). |
| `-c, --context <NAME>` | `STREAMCTL_CONTEXT` | `current_context` | Named saved server context. |
| `--server <URL>` | `STREAMCTL_SERVER` | Context URL | Override control-plane URL. |
| `--token <TOKEN>` | `STREAMCTL_TOKEN` | Context token | Override admin/bearer token (not saved unless `login`). |
| `-o, --output <FMT>` | — | `table` | `table`, `wide`, `json`, or `yaml`. |
| `-v, --verbose` | — | `false` | Verbose diagnostic logs to stderr (secrets scrubbed). |

### All `streamctl` Subcommands

| Command | Arguments & Flags | Purpose |
| :--- | :--- | :--- |
| `streamctl login` | `--token-stdin`, `--tls-insecure`, `--auth-header auto\|bearer\|x-admin-token` | Verifies token via `/v1/admin/overview` and saves named context. |
| `streamctl context <action>` | `list`, `use <name>`, `current`, `delete <name>` | Manages saved server contexts. |
| `streamctl get <resource>` | `overview`, `manifest`, `revisions`, `storage`, `runtime-policy`, `jobs [--status S --limit N]` | Reads live control-plane resources. |
| `streamctl diff` | `-f <path\|dir\|->` (repeatable), `-R/--recursive`, `--exit-code` (`2` on drift), `--prune`, `--allow-private-urls`, `--allow-env <VAR>` | Dry-runs multi-resource manifests cleanly in CI. |
| `streamctl apply` | `-f <path\|dir\|->` (repeatable), `-R/--recursive`, `--prune`, `--force-prune`, `-y/--yes` (required with `--prune`), `--allow-private-urls`, `--allow-env <VAR>` | Applies manifests declaratively with rollback safety. |
| `streamctl rollback <ver>` | `-y/--yes` | Rolls back active deployment manifest to version `<ver>`. |
| `streamctl storage <action>` | `list`, `status`, `test [id] [-f file.yaml] [--allow-private-urls]`, `verify-playback <id> [--origin URL]`, `set-default <id>` | Probes and configures storage profiles. |
| `streamctl jobs <action>` | `list [--status S --limit N]`, `watch [job_id] [--interval-ms 1500 --status S --limit N]`, `retry <job_id>`, `cancel <job_id>` | Monitors, retries, or cancels transcode jobs. |
| `streamctl audit` | `--limit <1..=500>` (default `50`) | Fetches immutable control-plane security audit trail. |
| `streamctl auth <action>` | `whoami`, `status`, `set-policy --mode ... [--allow-public-streams bool --playback-token-ttl-secs N --jwt-issuer ... --jwt-audience ... --oidc-jwks-uri ... --oidc-tenant-claim ... --jwt-hs256-secret ... --playback-signing-secret ...]`, `keys list`, `keys create --name N --role R [--tenant T --ttl-days D]`, `keys revoke <id>` | Full CLI auth & RBAC key lifecycle management. |
| `streamctl blueprint <target>` | `env\|docker-compose\|k8s-scaledjob\|ecs-fargate\|systemd\|three-plane-ecs\|three-plane-eks\|three-plane-compose\|external-custom-worker` (API-generated) or `observability\|storage-profile\|ec2-ecs\|eks-multi-cluster\|ec2-lambda-http\|ec2-compose` (local bundle) `[--db postgres\|sqlite --topology split\|all --worker-mode worker-once\|worker --api-image ... --playback-image ... --worker-image ... -o file]` | Exports 3-plane or single-node deployment manifests & env templates directly from live cluster state or local client bundle generators. |

### Concrete `streamctl` Workflow Examples
```bash
# 1. Authenticate using bootstrap token or admin API key
printf '%s' "$ADMIN_BOOTSTRAP_TOKEN" | streamctl login prod https://api.example.com --token-stdin

# 2. Diff and apply declarative policy + quota manifests in CI
streamctl diff -f ./cluster.yaml --exit-code
streamctl apply -f ./cluster.yaml

# 3. Verify browser playback CORS on storage profile
streamctl storage verify-playback prod-r2 --origin https://app.example.com

# 4. Generate 3-plane ECS deployment blueprint with pinned images
streamctl blueprint three-plane-ecs \
  --db postgres \
  --api-image ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main \
  --playback-image ghcr.io/ayushkumar0602/video-streaming-service-playback:main \
  --worker-image ghcr.io/ayushkumar0602/video-streaming-service-worker:main \
  -o ./ecs-3plane-blueprint.yaml
```

### Env Interpolation & Local Blueprint Notes (User Checklist)
- **`STREAM_*` Allowlist by Default:** `streamctl apply` and `streamctl diff` only interpolate `${STREAM_*}` environment variables by default (rejecting unallowlisted host env vars to prevent secret exfiltration). Generated local blueprints (`storage-profile`, `ec2-ecs`, `eks-multi-cluster`, `ec2-lambda-http`, `ec2-compose`) emit `STREAM_*`-prefixed placeholders (`STREAM_R2_ACCOUNT_ID`, `STREAM_STORAGE_ACCESS_KEY_ID`, `STREAM_ECS_CLUSTER_NAME`, etc.). Pass `--allow-env VAR_NAME` if your custom manifests reference non-`STREAM_*` variables.
- **`eks-multi-cluster` RBAC & Hardening:** Emits a namespaced `ServiceAccount`, `Role` (`batch/v1` `jobs` + `pods`), and `RoleBinding` alongside the Control Plane deployment, mounts `k8s_scratch_dir_env` into the worker `emptyDir` volume, and runs dispatched Jobs with `readOnlyRootFilesystem: true` and RFC 1123-sanitized labels.
- **`ec2-ecs` Container Override Contract:** `EcsTaskExecutor` overrides task commands with `["--mode", "worker-once", "--job-id", "<job_id>"]` and injects `STREAM_VIDEO_ID` / `STREAM_STORAGE_LOCATION` cleanly.
- **`ec2-compose` TLS Parity:** Generated Compose stacks configure PostgreSQL with `ssl=on` + `./certs:/etc/postgres-ssl:ro` matching `?sslmode=require` under hardened mode (or set `STREAM_DATABASE_URL` to your managed RDS Postgres DSN).
