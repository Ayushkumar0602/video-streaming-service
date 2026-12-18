# 06 — Storage Plane, Multi-Cloud BYOS, KMS/Cipher & Edge Signing Audit

Audited across all 12 source files in `crates/stream-storage/src/` (`aws_creds.rs`, `cipher.rs`, `cluster.rs`, `edge.rs`, `factory.rs`, `kms.rs`, `lib.rs`, `multipart.rs`, `playback_probe.rs`, `runtime.rs`, `ssrf.rs`, `upload.rs`) at commit `fbd28b7`.

## 1. Critical (P0) Storage & Credential Findings

### STOR-01 — Zero HTTP Timeouts on `OpenDalStorage` Transports
- **Locations:** `crates/stream-storage/src/lib.rs:102, 187`, `factory.rs:788, 861`, `ssrf.rs:39-55, 110-119`.
- **Issue:** Every OpenDAL backend passes `timeout: None` to `build_ssrf_safe_http_transporter`, and `build_ssrf_safe_http_client` sets **no** `connect_timeout`, `read_timeout`, `tcp_keepalive`, or `pool_idle_timeout`. A blackholed or slow-loris BYOS endpoint can hang API/worker tasks and `UploadLockRegistry` locks indefinitely. Even timeout-configured callers (`playback_probe.rs:19`, `kms.rs:128, 445`, `multipart.rs:144`, `factory.rs:144`) only set total `timeout`, omitting `connect_timeout` and `read_timeout`.
- **Remediation:** Add `connect_timeout(10s)`, `read_timeout(30s)`, `tcp_keepalive(30s)`, and `pool_idle_timeout(60s)` to `build_ssrf_safe_http_client`. Keep total `timeout = None` for streaming `OpenDalStorage` operations (protected by `connect_timeout` + `read_timeout`) and `Some(10-30s)` for KMS/control/probe clients.

### STOR-02 — `AwsCredentialChain` 26s+ Write-Lock Stall & No Stale-While-Revalidate
- **Locations:** `crates/stream-storage/src/aws_creds.rs:104-106, 211, 223-260, 352-530`, `lib.rs:335`, `kms.rs:748`.
- **Issue:** `resolve_for_region` (`247-259`) holds `self.cache.write().await` across the entire `resolve_uncached_dynamic(region).await?` network chain (10s ECS + 10s STS + 3×2s IMDSv2 = 26s+). Every concurrent S3 multipart signer and KMS call blocks on `cache.read().await`, and `try_resolve_cached_sync` returns `None`—stalling the process even when cached credentials still have 55–60s of valid lifetime. There are zero retries on transient STS 429/5xx, no stale-while-revalidate fallback, no negative-cache cooldown, and `AwsCredentialChain::new()` panics via `.expect(...)` on runtime paths. IMDSv2 tokens (`459-483`) are fetched with a 6h TTL and immediately discarded on every refresh.
- **Remediation:** Use a dedicated single-flight `refresh_lock: tokio::sync::Mutex<()>` while holding `cache: RwLock` only for nanosecond reads/writes; serve unexpired cached credentials during refresh and on transient refresh error; add 3-attempt jittered backoff + short failure cooldown; cache IMDSv2 tokens; replace `new()` with `try_new()?`.

### STOR-03 — Azure Blob Concurrent Multipart Block-ID Corruption & No-Op Abort
- **Locations:** `crates/stream-storage/src/factory.rs:89-95, 251-318`, `multipart.rs:111-142`.
- **Issue:** `AzureBlobSasSigner::init_multipart_upload` (`256`) returns constant `"azblob-block-list"`, and `presign_upload_part` (`274`) derives block IDs solely from `part_number` (`BASE64(format!("{part_number:06}"))`). Two concurrent or retried uploads targeting the same blob overwrite each other's uncommitted blocks, and `build_azblob_block_list_xml` (`multipart.rs:136-138`) commits `<Latest>` blocks—silently interleaving data from different uploads. `abort_multipart_upload_by_key` inherits a silent no-op (`factory.rs:89-95`).
- **Remediation:** Generate a unique fixed-length `upload_prefix` in `init_multipart_upload`, derive `block_id = BASE64("{upload_prefix}:{part_number:06}")` (maintaining uniform block-ID length per Azure Blob spec), and pass `multipart_upload_id` into `build_azblob_block_list_xml`.

### STOR-04 — `NoopDevCipher` Loopback Bypass
- **Location:** `crates/stream-storage/src/cipher.rs:416-426`.
- **Issue:** `validate_cipher_for_config` permits `NoopDevCipher` whenever `!cfg.security.hardened && is_loopback_host(&cfg.server.host)`—even when `allow_plaintext_dev_secrets == false`. Production services bound to `127.0.0.1` behind Nginx/Envoy/Caddy pass startup validation without encryption configured, only to fail later at `cluster.rs:238` or persist plaintext secrets.
- **Remediation:** Reject `NoopDevCipher` whenever `!cfg.security.allow_plaintext_dev_secrets || cfg.security.hardened`, regardless of bind host.

## 2. High-Severity (P1) Multi-Cloud BYOS, Edge & KMS Findings

### Multi-Cloud BYOS Parity (`factory.rs`, `lib.rs`, `cluster.rs`, `upload.rs`)
- **GCS BYOS blocked by S3-centric validation (`cluster.rs:1131-1137` vs `factory.rs:482-488`):** `normalize_profile_credentials` rejects empty `access_key_id` for all providers, even though GCS ignores `access_key_id` and uses only the Service Account JSON in `secret_access_key`.
- **GCS lacks `multipart_presigned` (`factory.rs:429-446`, `cluster.rs:747-754`):** `GcsV4SignedUrlSigner` only implements single-PUT `presign_put`/`presign_get`. Meanwhile `ClusterStorageResolver::status()` omits `Azblob`/`Gcs` default backends from `presigned_targets`.
- **S3 virtual-host vs. path-style drift (`lib.rs:178-204, 251-284, 314-340`, `multipart.rs:215, 323-339`):** `build_s3_operator` never passes `cfg.s3_virtual_host_style` to OpenDAL while `S3MultipartSigner` uses it; `from_s3_credentials_with_options` hardcodes `virtual_host_style: false` and swallows init errors via `.ok()`; `parse_host_and_uri` prepends `{bucket}.` even to IP literals (`127.0.0.1:9000` → `bucket.127.0.0.1:9000`).
- **`public_base_url` gaps (`lib.rs:82-87, 609-691`, `multipart.rs:595-612`):** `presign_get_for_edge` ignores `public_base_url` for `Azblob`/`Gcs`; `presign_put` always signs against internal OpenDAL endpoints; `StorageConfig.public_base_url` skips `validate_webhook_target_url`.
- **Streaming/copy/rollback gaps (`lib.rs:383-391, 560-591, 700-714`, `upload.rs:742-757`):** `copy_object` lacks an `AbortOnDropWriter` RAII guard (leaking uncommitted S3 multiparts on cancel); `rollback_s3_chunk` is a silent no-op when `writer_token` is `None`; `local_file_path` skips parent symlink verification when target is `NotFound`.

### Edge CDN Signing (`crates/stream-storage/src/edge.rs`)
- **Cloudflare HMAC cross-host replay (`edge.rs:64-79, 291-301`):** Signs only `"{path}[?{query}]\n{exp}"`, omitting `scheme` and `host`. Because `edge_hmac_secret` is global, a signature for `tenant-a.cdn.example.com` replays on any other host sharing that secret.
- **URL fragment corruption & parameter pollution (`edge.rs:64-79, 164-174, 228-242`):** Both `CloudflareHmacSigner` and `CloudFrontSignedUrlSigner` append query params to raw `trimmed` strings rather than a parsed `Url` (corrupting `#fragments` and allowing duplicate `exp`/`sig`/`Expires`/`Signature` params).
- **CloudFront prefix scope & Signed Cookies (`edge.rs:108-250`):** `sign_prefix_at` doesn't guard against root wildcards (`https://cdn.example.com/*`); `bucket_secs` is unclamped in `quantized_bucket_expiry`; CloudFront **Signed Cookies** are unimplemented.

### KMS Hardening (`crates/stream-storage/src/kms.rs`)
- **Unbounded error body leakage (`kms.rs:175-178, 228-231, 515-518`):** Both `VaultTransitKmsWrapper` and `AwsKmsHttpWrapper` read unbounded `resp.text().await` and embed raw upstream bodies into `CoreError::External`. Truncate to <=256 bytes and sanitize.
- **Missing AWS KMS `KeyId` pinning (`kms.rs:613-616`):** `TrentService.Decrypt` omits `"KeyId": self.key_id` and doesn't verify the returned `KeyId`, permitting decryption under any key accessible to the IAM role.
- **Vault Transit ignores `_context` (`kms.rs:160, 209`):** Forfeits context-bound key derivation and audit attribution.

### `ClusterStorageResolver` Scaling & Cache Coherence (`cluster.rs`, `runtime.rs`)
- **Connection-pool & KMS explosion (`cluster.rs:158, 623-727`, `factory.rs:143-163, 788-798`):** `sync_from_store()` eagerly decrypts and constructs an `OpenDalStorage` for **every profile across all tenants (including disabled ones)** on every pod, allocating 2+ `reqwest::Client` pools per profile. At 1,000 profiles × 20 pods = 40,000+ HTTP pools and 20,000 sequential KMS `Decrypt` calls on deploy.
- **Redundant builds (`cluster.rs:267, 304, 388, 431, 925-1004`):** `upsert_profile` builds the backend **3 times** (test → persist [discarded] → `sync_from_store` re-decrypt).
- **Sync races & silent drops (`cluster.rs:470-489, 623-727, 806-887`):** No async mutex around `sync_from_store()` (out-of-order overwrite); transient KMS errors silently drop the profile from cache via `continue` (`659, 676`); `control_bus.publish` errors are discarded (`let _ =`).
- **`RuntimeStorageResolver` durability (`runtime.rs:69-94, 278-296, 352-449`):** Defaults to ephemeral random key (`LocalAesGcmCipher::ephemeral_for_tests()`), mutates memory *before* persisting to disk, and sets `0o600` *after* writing `.json.tmp` (permission TOCTOU).
- **`playback_probe.rs:69, 98, 133, 147-175`:** Passing `Some(&NoopEdgeUrlSigner)` in `PresignedGet` mode probes the **unsigned** `public_url` instead of calling `presign_get_for_edge`; allocates a new `reqwest::Client` per probe.

## 3. Zeroization & Defense-in-Depth (`P2`)

- Deserialize KMS/STS responses into typed structs with `Zeroizing<String>` fields instead of `serde_json::Value` (`kms.rs:234-247, 534-551, 617-632`, `aws_creds.rs:341-531`).
- Zeroize SigV4 derived keys in `multipart.rs:359-364` and AEAD/key-file buffers in `cipher.rs:60-108, 455-511`; enable `rsa` `zeroize` feature in `Cargo.toml`; remove plaintext `secret_access_key` from `RuntimeState.r2_config` (`runtime.rs:51`).
- Refactor `ClusterStorageResolver` to lazy bounded LRU (128–256 active backends) backed by **two process-wide shared `reqwest::Client` pools** (`allow_private = false/true`), serialized with a `sync_lock` mutex.
