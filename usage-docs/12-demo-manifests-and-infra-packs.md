# 12 — Demo Manifests & Copy-Paste Infrastructure Packs

Copy-paste, production-hardened manifest packs covering declarative cluster GitOps (`streamstudio.io/v1alpha2`), Kubernetes (EKS/GKE/AKS) 3-plane deployment + split Ingress, AWS ECS Fargate Task Definitions + IAM + S3 CORS, and Docker Compose + Nginx TLS reverse proxy.

> Every GHCR image below is multi-arch (`linux/amd64` + `linux/arm64`) from <https://github.com/Ayushkumar0602/video-streaming-service/pkgs/container>. Replace `:main` with `:sha-<commit>` for immutable production deployments.

---

## 1. Declarative GitOps Multi-Resource Pack (`cluster.yaml`)

Apply atomically via `streamctl`:
```bash
printf '%s' "$ADMIN_BOOTSTRAP_TOKEN" | streamctl login prod https://api.example.com --token-stdin
streamctl diff -f cluster.yaml --exit-code
streamctl apply -f cluster.yaml
```

```yaml
# cluster.yaml — Complete streamstudio.io/v1alpha1 + v1alpha2 production baseline
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: prod-dispatch
spec:
  topology: ecs                         # embedded | ecs | eks | remote_worker
  worker_executor: ecs_task             # embedded | kubernetes_job | ecs_task | external_webhook
  accel: auto                           # auto | cpu | nvenc | videotoolbox | vaapi | qsv
  max_concurrent_jobs: 4
  min_free_staging_gb: 5
  worker_image: ghcr.io/ayushkumar0602/video-streaming-service-worker:main
  ecs_cluster: vss-media-cluster
  ecs_task_definition: vss-worker-once:1
  ecs_region: us-east-1
  ecs_launch_type: FARGATE
  ecs_subnets: ["subnet-priv-1", "subnet-priv-2"]
  ecs_security_groups: ["sg-worker-private"]
  ecs_assign_public_ip: false
  ecs_task_cpu: "2048"
  ecs_task_memory: "4096"
---
api_version: streamstudio.io/v1alpha2
kind: RuntimePolicy
metadata:
  name: prod-runtime-policy
spec:
  media_defaults:
    profiles: ["360p", "480p", "720p", "1080p"]
    remux_if_compatible: true
    encryption_mode: aes128             # none | aes128
    encode_preset: veryfast             # never raw NVENC p1..p7 strings
    ffmpeg_threads: 0
    segment_duration_secs: 4
    gop_size: 96
    distributed_chunking: true
    distributed_split_min_secs: 300
  abr_player:
    strategy: youtube_balanced
    default_bandwidth_bps: 8000000
    min_buffer_secs: 8
    max_buffer_secs: 30
    direct_segment_uris: true           # zero-hop CDN/presigned delivery
  edge_delivery:
    edge_signing_mode: presigned_get    # or cloudfront_prefix / cloudflare_hmac
    signed_url_ttl_secs: 300
    cloudfront_prefix_bucket_secs: 60
  retention:
    upload_retention_secs: 172800
    enable_upload_resumption: true
    recommended_chunk_bytes: 8388608
    deletion_batch_size: 1000
    deletion_max_retries: 12
  security:
    embed_frame_ancestors: ["https://app.example.com"]
    enable_hsts: true
    csp_extra_media_origins: ["https://s3.us-east-1.amazonaws.com"]
  playback_plane:
    cookie_enabled: true
    suppress_unsigned_direct_urls: true
  distributed_transcode:
    enabled: true
    split_min_secs: 300
---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: global-default-quota
spec:
  tenant_id: "*"                        # wildcard fallback for all tenants
  max_storage_bytes: 214748364800       # 200 GiB
  max_concurrent_uploads: 10
  max_active_jobs: 8
  max_video_duration_secs: 7200
  max_source_pixels: 8294400            # 4K ceiling (3840x2160)
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: prod-s3
spec:
  id: prod-s3
  tenant_id: null
  provider: s3
  bucket: my-prod-video-bucket
  region: us-east-1
  upload_mode: direct_presigned
  edge_delivery: presigned
  signed_url_ttl_secs: 300
  delete_raw_after_ready: true
  is_default_upload: true
  enabled: true
  secret_ref: secret://profile/prod-s3
```

---

## 2. Kubernetes (EKS / GKE / AKS) Full 3-Plane Demo Pack (`k8s-3plane.yaml`)

This manifest runs `control-plane`, `playback`, and DB-less `worker` in isolated Deployments behind a single Kubernetes Ingress that routes `/streams/*` (including `/streams/*/encryption.key`) and `/watch/*` to `stream-playback`:

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: video-streaming
---
apiVersion: v1
kind: Secret
metadata:
  name: vss-secrets
  namespace: video-streaming
type: Opaque
stringData:
  STREAM_MASTER_KEY: "REPLACE_64_HEX_CHARS_FROM_openssl_rand_-hex_32"
  STREAM_WORKER_CONTROL_TOKEN: "REPLACE_64_HEX_CHARS"
  STREAM_AUTH__PLAYBACK_SIGNING_SECRET: "REPLACE_64_HEX_CHARS"
  STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN: "REPLACE_48_HEX_CHARS"
  STREAM_DATABASE__URL: "postgres://stream_app:PASSWORD@pg.internal:5432/video_streaming?sslmode=require"
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: stream-control-plane
  namespace: video-streaming
spec:
  replicas: 2
  selector:
    matchLabels: { app: stream-control-plane }
  template:
    metadata:
      labels: { app: stream-control-plane }
    spec:
      serviceAccountName: vss-control-plane-sa # IAM/IRSA role for S3 + KMS
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
      containers:
        - name: control-plane
          image: ghcr.io/ayushkumar0602/video-streaming-service-control-plane:main
          ports:
            - containerPort: 8080
          envFrom:
            - secretRef: { name: vss-secrets }
          env:
            - { name: STREAM_SERVER__HOST, value: "0.0.0.0" }
            - { name: STREAM_SERVER__PORT, value: "8080" }
            - { name: STREAM_SERVER__CORS_ALLOWED_ORIGINS, value: "https://app.example.com" }
            - { name: STREAM_SERVER__RATE_LIMIT_RPS, value: "60" }
            - { name: STREAM_STORAGE__BACKEND, value: "s3" }
            - { name: STREAM_STORAGE__S3_BUCKET, value: "my-prod-video-bucket" }
            - { name: STREAM_STORAGE__S3_REGION, value: "us-east-1" }
            - { name: STREAM_STORAGE__EDGE_SIGNING_MODE, value: "presigned_get" }
            - { name: STREAM_STORAGE__DELETE_RAW_AFTER_READY, value: "true" }
            - { name: STREAM_AUTH__MODE, value: "oidc" }
            - { name: STREAM_AUTH__OIDC_JWKS_URI, value: "https://cognito-idp.us-east-1.amazonaws.com/POOL_ID/.well-known/jwks.json" }
            - { name: STREAM_AUTH__JWT_ISSUER, value: "https://cognito-idp.us-east-1.amazonaws.com/POOL_ID" }
            - { name: STREAM_AUTH__JWT_AUDIENCE, value: "CLIENT_ID" }
            - { name: STREAM_AUTH__OIDC_TENANT_CLAIM, value: "custom:tenant_id" }
            - { name: STREAM_AUTH__ALLOW_PUBLIC_STREAMS, value: "false" }
            - { name: STREAM_SECURITY__HARDENED, value: "true" }
            - { name: STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN, value: "false" }
            - { name: STREAM_SECURITY__ADMIN_LISTEN_ADDR, value: "0.0.0.0:9090" }
          readinessProbe:
            httpGet: { path: /healthz/ready, port: 8080 }
            initialDelaySeconds: 5
            periodSeconds: 10
          livenessProbe:
            httpGet: { path: /healthz/live, port: 8080 }
            initialDelaySeconds: 5
            periodSeconds: 15
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: stream-playback
  namespace: video-streaming
spec:
  replicas: 3
  selector:
    matchLabels: { app: stream-playback }
  template:
    metadata:
      labels: { app: stream-playback }
    spec:
      serviceAccountName: vss-playback-sa # IAM/IRSA role for S3 presigned_get + KMS Decrypt
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
      containers:
        - name: playback
          image: ghcr.io/ayushkumar0602/video-streaming-service-playback:main
          ports:
            - containerPort: 8080
          envFrom:
            - secretRef: { name: vss-secrets }
          env:
            - { name: STREAM_SERVER__HOST, value: "0.0.0.0" }
            - { name: STREAM_SERVER__PORT, value: "8080" }
            - { name: STREAM_SERVER__CORS_ALLOWED_ORIGINS, value: "https://app.example.com" }
            - { name: STREAM_SERVER__RATE_LIMIT_RPS, value: "60" }
            - { name: STREAM_SERVER__STREAMS_RATE_LIMIT_RPS, value: "400" }
            - { name: STREAM_SERVER__STREAMS_RATE_LIMIT_BURST, value: "1000" }
            - { name: STREAM_DATABASE__ACQUIRE_TIMEOUT_SECS, value: "10" }
            - { name: STREAM_STORAGE__BACKEND, value: "s3" }
            - { name: STREAM_STORAGE__S3_BUCKET, value: "my-prod-video-bucket" }
            - { name: STREAM_STORAGE__S3_REGION, value: "us-east-1" }
            - { name: STREAM_STORAGE__EDGE_SIGNING_MODE, value: "presigned_get" }
            - { name: STREAM_AUTH__MODE, value: "oidc" }
            - { name: STREAM_AUTH__OIDC_JWKS_URI, value: "https://cognito-idp.us-east-1.amazonaws.com/POOL_ID/.well-known/jwks.json" }
            - { name: STREAM_AUTH__JWT_ISSUER, value: "https://cognito-idp.us-east-1.amazonaws.com/POOL_ID" }
            - { name: STREAM_AUTH__JWT_AUDIENCE, value: "CLIENT_ID" }
            - { name: STREAM_AUTH__OIDC_TENANT_CLAIM, value: "custom:tenant_id" }
            - { name: STREAM_AUTH__ALLOW_PUBLIC_STREAMS, value: "false" }
            - { name: STREAM_SECURITY__HARDENED, value: "true" }
            - { name: STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN, value: "false" }
          readinessProbe:
            httpGet: { path: /healthz/ready, port: 8080 }
            initialDelaySeconds: 5
            periodSeconds: 10
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: stream-worker
  namespace: video-streaming
spec:
  replicas: 4
  selector:
    matchLabels: { app: stream-worker }
  template:
    metadata:
      labels: { app: stream-worker }
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
      containers:
        - name: worker
          image: ghcr.io/ayushkumar0602/video-streaming-service-worker:main
          # Pass ONLY flags (entrypoint is already `stream-worker`)!
          args: ["--mode", "worker"]
          env:
            - { name: STREAM_CONTROL_PLANE_URL, value: "http://stream-control-plane.video-streaming.svc.cluster.local:8080" }
            - { name: STREAM_WORKER__EXECUTOR_KIND, value: "k8s-cpu-pool" }
            - { name: STREAM_TRANSCODER__MAX_CONCURRENT_JOBS, value: "2" }
            - { name: STREAM_TRANSCODER__RAW_STAGING_DIR, value: "/tmp/staging" }
            - name: STREAM_WORKER_CONTROL_TOKEN
              valueFrom:
                secretKeyRef: { name: vss-secrets, key: STREAM_WORKER_CONTROL_TOKEN }
          volumeMounts:
            - { name: staging, mountPath: /tmp/staging }
      volumes:
        - name: staging
          emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: stream-control-plane
  namespace: video-streaming
spec:
  selector: { app: stream-control-plane }
  ports: [{ port: 8080, targetPort: 8080 }]
---
apiVersion: v1
kind: Service
metadata:
  name: stream-playback
  namespace: video-streaming
spec:
  selector: { app: stream-playback }
  ports: [{ port: 8080, targetPort: 8080 }]
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: vss-ingress
  namespace: video-streaming
  annotations:
    nginx.ingress.kubernetes.io/use-regex: "true"
spec:
  rules:
    - host: video.example.com
      http:
        paths:
          # Route all `/streams/*` (including `/streams/*/encryption.key`), `/watch/*`,
          # and `/v1/videos/*/abr-config` to `stream-playback`
          - path: /streams
            pathType: Prefix
            backend: { service: { name: stream-playback, port: { number: 8080 } } }
          - path: /watch
            pathType: Prefix
            backend: { service: { name: stream-playback, port: { number: 8080 } } }
          - path: /v1/videos/[^/]+/abr-config
            pathType: ImplementationSpecific
            backend: { service: { name: stream-playback, port: { number: 8080 } } }
          - path: /
            pathType: Prefix
            backend: { service: { name: stream-control-plane, port: { number: 8080 } } }
```

---

## 3. AWS ECS Fargate Task Definition Snippets & Required S3 CORS

### AWS S3 Bucket CORS JSON (Mandatory for Direct Browser Uploads & Playback)
Apply on your S3 bucket (`aws s3api put-bucket-cors --bucket <BUCKET> --cors-configuration "$(cat cors.json)"`):
```json
{
  "CORSRules": [
    {
      "AllowedHeaders": ["*"],
      "AllowedMethods": ["GET", "PUT", "POST", "HEAD"],
      "AllowedOrigins": ["https://app.example.com", "http://localhost:5173"],
      "ExposeHeaders": ["ETag"],
      "MaxAgeSeconds": 3600
    }
  ]
}
```

### IAM Policy for `control-plane` & `playback` Task Roles
- **`control-plane` task role:** `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket`, `s3:AbortMultipartUpload`, `s3:ListMultipartUploadParts` on bucket + `kms:Encrypt`, `kms:Decrypt`, `kms:GenerateDataKey`.
- **`playback` task role:** `s3:GetObject`, `s3:ListBucket` on bucket + `kms:Decrypt` (required so `stream-playback` generates working S3 `presigned_get` URLs!).
- **`worker` task role (DB-less HTTPS mode):** zero S3/DB permissions required.

### ECS Fargate Container Definition (`stream-worker` Example)
```json
{
  "name": "worker",
  "image": "ghcr.io/ayushkumar0602/video-streaming-service-worker:main",
  "essential": true,
  "command": ["--mode", "worker"],
  "environment": [
    { "name": "STREAM_CONTROL_PLANE_URL", "value": "https://cp.internal" },
    { "name": "STREAM_WORKER__EXECUTOR_KIND", "value": "ecs-fargate-cpu" },
    { "name": "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS", "value": "2" }
  ],
  "secrets": [
    { "name": "STREAM_WORKER_CONTROL_TOKEN", "valueFrom": "arn:aws:secretsmanager:us-east-1:ACCOUNT:secret:vss:STREAM_WORKER_CONTROL_TOKEN::" }
  ]
}
```

---

## 4. Production Docker Compose 3-Plane + Redis + MinIO + Nginx Example

See [`docker-compose.production.yml`](../docker-compose.production.yml) in the repository root for the ready-to-run hardened 3-plane Compose template (`read_only: true`, `cap_drop: [ALL]`, non-root `10001:10001`, PostgreSQL TLS `ssl=on`, `STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN: "false"`, shared Secrets forwarded identically to both `control-plane` and `playback`), enforce TLS Postgres (`?sslmode=require` on `STREAM_DATABASE__URL`), and pair with Nginx routing `/streams/` (including `/streams/*/encryption.key`), `/watch/`, and `/v1/videos/*/abr-config` (`~ ^/(streams/|watch/|v1/videos/[^/]+/abr-config$)`) -> `playback:8080`, and `/` -> `control-plane:8080`:

```nginx
server {
  listen 443 ssl http2;
  server_name video.example.com;

  location ~ ^/(streams/|watch/|v1/videos/[^/]+/abr-config$) {
    proxy_pass http://playback:8080;
    proxy_set_header X-Forwarded-Proto https;
  }
  location / {
    proxy_pass http://control-plane:8080;
    proxy_set_header X-Forwarded-Proto https;
  }
}
```
