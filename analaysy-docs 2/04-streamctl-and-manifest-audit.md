# 04 — `streamctl` Security & Declarative Manifest Schema Audit

Audited across `crates/streamctl/src/*`, `crates/stream-core/src/manifest.rs`, and `crates/stream-api/src/routes/manifest.rs` at commit `fbd28b7`.

## 1. `streamctl` Security Audit (`crates/streamctl/src/*`)

### P0 — Secret Exfiltration via Over-Broad `${STREAM_*}` Default Allowlist
- **Location:** `crates/streamctl/src/loader.rs:100-102`
- **Issue:** `is_env_var_allowed` permits interpolating **any** environment variable starting with `STREAM_` without requiring `--allow-env`. In operator shells or CI pipelines, this includes high-privilege control-plane secrets: `STREAM_MASTER_KEY`, `STREAM_DATABASE__URL`, `STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN`, `STREAM_AUTH__JWT_HS256_SECRET`, `STREAM_AUTH__PLAYBACK_SIGNING_SECRET`, and `STREAM_WORKER_CONTROL_TOKEN`. Applying or diffing an untrusted manifest referencing `${STREAM_MASTER_KEY}` in any non-secret field (e.g., `metadata.labels`, `spec.compute.webhook_url`, `public_base_url`) silently exfiltrates the secret to the control plane and stores it in unredacted manifest revisions.
- **Remediation:** Restrict default interpolation to an explicit non-secret namespace (e.g., `STREAM_MANIFEST_*` or `STREAM_PUBLIC_*`) and require explicit `--allow-env VAR_NAME` for anything else. Explicitly deny known secret variable names (`STREAM_MASTER_KEY`, `*_SECRET`, `*_TOKEN`, `*_PASSWORD`, `STREAM_DATABASE__URL`) unless explicitly permitted via `--allow-secret-env`.

### P0 — `tls_insecure` & Auth Token Silently Inherited Across `--server` Override
- **Location:** `crates/streamctl/src/config.rs:289-340`
- **Issue:** When an operator runs `streamctl --server https://prod.example.com apply ...` without `--context`, `resolve_effective_connection_with_env` still loads `config.current_context` (`297-305`). If `current_context` is a local dev context with `tls_insecure = true`, `ResolvedConnection` inherits `tls_insecure: true` (`337`), `is_production: false` (`339`), `auth_header` (`334`), and—if `--token` is omitted—sends the dev token to the production server while silently disabling TLS certificate verification.
- **Remediation:** Whenever `--server` is explicitly passed without `--context`, do **not** inherit `tls_insecure`, `token`, `auth_header`, or `is_production` from `current_context`; default to `tls_insecure: false` and require explicit `--token` / `STREAMCTL_TOKEN`.

### P1 — Weak Production Context Guard
- **Location:** `crates/streamctl/src/config.rs:63-69`
- **Issue:** `ContextEntry::is_production()` only matches exact `environment.eq_ignore_ascii_case("production")` (or `production: true`), missing `"prod"`, `"prd"`, `"prod-us-east"`, or context names containing `"prod"`.
- **Remediation:** Match normalized tokens (`production`, `prod`, `prd`, or prefix/suffix `prod-*`/`*-prod`) across both `environment` and `name`.

### P1 — Manifest File Read TOCTOU & Block-Scalar False Positives
- **Locations:** `crates/streamctl/src/loader.rs:313-324, 384-452, 107`
- **Issue:**
  1. Checks `fs::metadata(&path).len() > MAX_MANIFEST_FILE_BYTES`, then calls `fs::read_to_string(&path)` without a `Read::take(MAX_MANIFEST_FILE_BYTES + 1)` cap on the open handle (TOCTOU).
  2. `check_yaml_alias_bomb_budget` (`384-452`) does not track YAML block scalars (`|` / `>`), so `&` or `*` inside multi-line PEM certificates or descriptions can falsely trigger anchor/alias rejection.
  3. Error redaction (`107`) skips values `< 3` bytes and misses URL-encoded substrings of secrets.

### P1 — Blueprint Bootability & Security Gaps (`crates/streamctl/src/blueprints.rs`)
- `ec2-ecs` (`396-408`) and `eks-multi-cluster` (`562-571`) set `STREAM_SECURITY__HARDENED=true` without required CORS, rate-limit, auth mode, or worker token env vars—crashing immediately on boot.
- `eks-multi-cluster` (`428-435, 511`) omits `k8s_env_from_secrets`/`k8s_service_account` on spawned Jobs, omits `readOnlyRootFilesystem: true` on control-plane, and omits the `playback` Deployment/Service.
- `ec2-compose` (`685-729`) omits `playback` and couples `worker` directly to `STREAM_DATABASE__URL` + `STREAM_MASTER_KEY`.
- `ec2-lambda-http` (`640-644`) couples `worker-http` to DB + `STREAM_MASTER_KEY` and uses port `8081` (drifting from `usage-docs/00:16`).

## 2. Declarative Manifest Schema Audit (`crates/stream-core/src/manifest.rs`)

### P1 — Missing `#[serde(deny_unknown_fields)]`
Every manifest struct uses `#[serde(default)]` without `deny_unknown_fields`. Any typo in a security or topology field (e.g., `hardend: true`, `webhook_envelop_mode`) is silently ignored and falls back to permissive defaults.

### P1 — `v1alpha1` vs `v1alpha2` Drift & Conflicting Overlapping Fields
- `validate_api_version` (`manifest.rs:11-12, 856-864`) accepts `v1alpha1` and `v1alpha2` interchangeably for every resource kind.
- Overlapping fields have no conflict detection:
  1. `spec.auth_idp.mode` (`312`) vs `spec.playback_plane.auth_mode` (`575`) — `effective_auth_idp` (`1134-1145`) silently overrides without erroring on conflict.
  2. `spec.abr_player.cookie_enabled` (`460`) vs `spec.playback_plane.cookie_enabled` (`577`).
  3. `spec.media_defaults.{distributed_chunking, distributed_split_min_secs}` (`358-360`) vs `spec.distributed_transcode.{enabled, split_min_secs}` (`591-593`).
  4. `spec.edge_delivery.{edge_signing_mode, signed_url_ttl_secs}` (`487-489`) vs `spec.storage_profiles[].{edge_delivery, signed_url_ttl_secs}` (`259-260`).
  5. `MediaDefaultsSpec::segment_duration_secs` defaults to `4` (`331-333`) vs `TranscoderConfig` default `2` (`config.rs:740`).

### P1 — Unvalidated Subtrees (`manifest.rs:1791-1846`, `1403-1433`, `1694-1734`)
- `PlatformManifestV1.metadata.name` is unvalidated (`1797-1799`).
- `spec.metadata_store` (`189-193`), `spec.secrets_kms` (`229-232`), `spec.retention` (`403-414`), and `spec.observability` (`529-536`) are completely unvalidated.
- `spec.job_queue` (`207-213`): only `provider` is validated; `endpoint` (SSRF surface), `queue_name`, `visibility_secs` (`0` allowed), and `dlq_name` are unvalidated.
- `spec.compute` (`886-997`): `topology`, `accel`, `k8s_namespace`, `k8s_ca_cert_pem`, `k8s_run_as_user` (`0` = root allowed), `ecs_launch_type`, and `webhook_envelope_mode` are unvalidated; `webhook_url` allows plaintext `http://`; `k8s_api_endpoint` loopback check (`918-919`) misses `127.x.x.x` beyond `127.0.0.1`.
- `spec.abr_player` (`1110-1122`): `strategy` and `min_payload_sample_bytes` (`0` allowed) are unvalidated.
- `spec.media_defaults.gop_size` (`356`) allows `0`; `spec.playback_plane` (`1125-1132`) ignores `streams_rate_limit_rps`.
- `validate_manifest_stream_with_options` (`1694-1734`) does not cross-check duplicate profile/quota IDs or multiple `is_default_upload: true` across standalone documents and `DeploymentManifest.spec`.

### P1 — Secret Redaction Leaks in `PlatformManifestV1::redacted()` (`manifest.rs:1758-1765`, `1388-1390`)
`redacted()` (and `RuntimePolicyResource::redacted()`, which is just `self.clone()`) fails to scrub:
- `spec.metadata_store.read_replica_url_secret` (`192`) — raw `postgres://user:pass@host/db` leaks into `to_yaml()` and `canonical_sha256()`.
- `spec.job_queue.endpoint` (`209`) — raw `redis://:password@host:6379` leaks.
- `spec.storage_profiles[].{endpoint, public_base_url}` (`251, 254`) and `spec.auth_idp.jwks_uri` (`314`) — unredacted userinfo.
- `spec.compute.k8s_bearer_token_secret_ref` (`92`) — not required to start with `secret://` and unredacted in `Debug`.

## 3. Server-Side Manifest Apply, Batch & Rollback Atomicity (`stream-api/src/routes/manifest.rs`)

- **P1 — No Concurrency Control (`manifest.rs:268-391, 394-738, 741-903, 1415-1519`):** Concurrent `apply_manifest`, `batch_manifests`, and `rollback_manifest` calls have no DB advisory lock or optimistic revision/ETag check. Concurrent calls interleave, and `compensate_batch_step4` (`1415-1519`) blindly overwrites newer committed revisions with stale `prior_*` snapshots.
- **P1 — Incomplete `runtime_policy` Compensation (`manifest.rs:1493-1516`):** When `prior_runtime_policy` was `None` (fresh cluster), rollback skips resetting `runtime_policy`, leaving the failed batch's policy active in DB and cache.
- **P1 — Event Broadcast Before DB Persistence (`manifest.rs:1208-1226`):** `persist_and_broadcast_runtime_policy` publishes `ClusterEvent` to peers *before* `persist_redacted_revision` succeeds, diverging cluster state on DB write failure.
- **P2 — Missing Restart-Required Warnings:** Mutating boot-time fields (`metadata_store`, `job_queue`, `secrets_kms`, `observability.worker_metrics_listen_addr`) returns `200 OK` with no `restart_required: true` indicator or list of fields needing pod restart.

## 4. Recommended Multi-Infra Schema Adjustments

To support arbitrary cloud/on-prem infrastructure combinations cleanly without invalid cross-provider field mixtures:

1. **Replace flat 35-field `ComputeAttachmentSpec` (`manifest.rs:81-137`) with a tagged enum:**
   ```rust
   #[derive(Debug, Clone, Serialize, Deserialize)]
   #[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
   pub enum ComputeExecutorSpec {
       Embedded(EmbeddedWorkerSpec),
       KubernetesJob(KubernetesJobSpec), // includes gpu_limit, tolerations, affinity, runtime_class_name
       EcsTask(EcsTaskSpec),             // includes capacity_provider, spot_fallback, subnets, sg
       ExternalWebhook(ExternalWebhookSpec),
       AwsLambda(AwsLambdaSpec),         // function_arn, invocation_type: Event, region
   }
   ```
2. **Apply the same tagged-enum pattern** to `JobQueueAttachmentSpec` (`Postgres`, `RedisStreams`, `HttpBridge`, `Sqs`), `SecretsKmsAttachmentSpec` (`LocalMasterKey`, `AwsKms`, `VaultTransit`, `GcpKms`, `AzureKeyVault`), and `MetadataStoreAttachmentSpec` (`Postgres`, `Sqlite`).
3. **Add `reload_class` metadata** (`hot_reload` vs `restart_required`) to apply/diff responses so `streamctl diff` and `streamctl apply` explicitly flag changes that require a rolling restart.
4. **Enforce server-side optimistic concurrency** (`expected_revision` checked inside a Postgres advisory lock `pg_advisory_xact_lock` during `apply`/`batch`/`rollback`) so GitOps CI pipelines never race.
