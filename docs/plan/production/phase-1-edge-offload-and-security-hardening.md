# Phase 1 — Zero-Proxy Edge Delivery Signers, KMS Secret Protection & Security Hardening

**Priority:** Critical Security & Egress Elimination (Required before exposing to external users/traffic on AWS/Azure/Cloudflare)  
**Crates Touched:** `stream-core`, `stream-storage`, `stream-api`, `stream-server`, `stream-worker`

---

## 1. Implementation Plan (LLD & SOLID Design)

### 1.1 Pluggable `EdgeUrlSigner` Implementations (`stream-core` + `stream-storage` / new `stream-edge` module)
* **Problem:** `AppState.url_signer` is hardcoded to `NoopEdgeUrlSigner` (`stream-server/src/lib.rs:212`). Proxying `.mp4`/`.m4s` range chunks through EC2 charges AWS egress and ties up API sockets. Meanwhile, turning on `redirect_segments_to_public_url` without signing forces customers to make their buckets public!
* **Design (Strategy Pattern / OCP):**
  * Extend `EdgeUrlSigner` (`crates/stream-core/src/ports.rs`) or inject per-storage-location `Arc<dyn EdgeUrlSigner>` cleanly inside a new `EdgeDeliveryRouter`:
    * `NoopEdgeUrlSigner` (fallback origin proxy or public unauthenticated CDN)
    * **`S3PresignedGetSigner`** (uses OpenDAL `op.presign_read(key, ttl)` — works out of the box with **private AWS S3 AND private Cloudflare R2 buckets**! Viewers get `307 Temporary Redirect` directly to time-limited signed R2/S3 `GET` URLs preserving browser `Range` headers and `0` EC2 data egress!)
    * **`CloudflareHmacSigner`** (signs Cloudflare Worker / CDN custom-domain URLs with `exp` + `HMAC-SHA256` token compatible with Cloudflare edge verification)
    * **`CloudFrontSignedUrlSigner`** (RSA-SHA1 canned/custom policy signature using KMS/PEM key ID)
    * **`AzureSasUrlSigner`** (for Phase 3 Azure Blob SAS redirects)
  * **Route integration (`stream-api/src/routes/streams.rs`):**
    * Resolve `(storage, edge_signer)` per `video.storage_location`.
    * **Manifests (`master.m3u8`, `v_*/playlist.m3u8`, `manifest.mpd`, `storyboard.vtt`) stay served by API/CDN cache** (tiny KB payloads, enforcing playback auth & `?profiles=` filtering), while **all heavy binary artifacts (`media.mp4`, `.m4s`, `.jpg`, `sprite.jpg`) redirect `307` directly to the edge/presigned URL** when edge signing is enabled!
    * **Strict cache headers:** `Cache-Control: private, no-store` on presigned redirects (never cache another viewer's expiring signed URL in a shared proxy!), OR deterministic bucket-aligned expiry buckets (`floor(now / 60) * 60 + ttl`) when edge caching is desired.

### 1.2 Envelope Encryption for Stored Runtime Credentials (`SecretCipher` Port)
* **Problem:** `data/r2-runtime.json` stores `secret_access_key` plaintext on disk.
* **Design (DIP + SRP):**
  * Define `SecretCipher` trait in `stream-core/src/ports.rs`:
    ```rust
    #[async_trait]
    pub trait SecretCipher: Send + Sync {
        fn provider_name(&self) -> &'static str;
        async fn encrypt(&self, context: &str, plaintext: &[u8]) -> CoreResult<EncryptedSecret>;
        async fn decrypt(&self, context: &str, blob: &EncryptedSecret) -> CoreResult<Vec<u8>>;
    }
    ```
    where `EncryptedSecret { key_id: String, algorithm: String, nonce_b64: String, ciphertext_b64: String, wrapped_dek_b64: Option<String> }` (`AAD = context`, e.g., `"storage_profile:<id>"` binding ciphertext to its exact profile ID to stop ciphertext swapping!).
  * Implementations:
    * `LocalAesGcmCipher` (AEAD `AES-256-GCM` keyed from `STREAM_MASTER_KEY` env var / KMS-bootstrapped key; refuses to save unencrypted secrets in non-dev mode unless explicitly allowed).
    * `AwsKmsEnvelopeCipher` (generates per-secret DEK via KMS `GenerateDataKey`, encrypts DEK with KMS CMK, caches unwrapped DEK strictly in memory with short TTL or decrypts on reload).
    * `NoopDevCipher` (**strictly gated** behind explicit `security.allow_plaintext_dev_secrets = true` on localhost dev only; **hard startup validation error** if used with remote bind + external storage!).

### 1.3 Socket-Level Anti-Rebinding SSRF Protection (`stream-core` / `stream-storage` / `stream-worker`)
* **Problem:** Checking DNS before `reqwest`/`OpenDAL` opens a connection suffers from DNS rebinding TOCTOU.
* **Design:**
  * Build a shared `ValidatedPublicDnsResolver` implementing `reqwest::dns::Resolve` in a shared security helper (`stream-core` or `stream-security`):
    * Inspects **every** resolved `SocketAddr` right before TCP `connect()`.
    * Rejects loopback (`127.0.0.0/8`, `::1`), RFC1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), link-local / cloud IMDS (`169.254.0.0/16`, `fe80::/10`), multicast, unspecified, and IPv4-mapped IPv6 (`::ffff:127.0.0.1`, `::ffff:169.254.169.254`)!
  * Wire `ValidatedPublicDnsResolver` into BOTH `HttpWebhookNotifier` (`stream-worker`) AND `OpenDalStorage::from_s3_credentials` custom HTTP client when `allow_private_endpoints == false`!

### 1.4 Control-Plane Auth Hardening & Immutable Audit Log
* **Problem:** `AuthMode::Disabled` leaves `/v1/storage/*`, `/v1/diagnostics/logs`, and CRUD open on `:8080`, and admin mutations have no durable audit trail.
* **Design:**
  * Introduce `[security]` config:
    * `admin_bootstrap_token: Option<String>` / `protect_admin_routes: bool` (if non-loopback `0.0.0.0` bind and `auth.mode == Disabled`, require explicit `allow_unauthenticated_admin = true` or generate/read an `admin_bootstrap_token` printed once at boot — fail closed on production deployments!).
    * `cors_allowed_origins`: warn/reject `*` in production preset when auth/admin routes are enabled.
  * Add `audit_events` table (SQLite migration + Postgres schema): `(id, occurred_at, actor_subject, actor_role, tenant_id, action, target_type, target_id, outcome, source_ip, metadata_json)` — **secrets stripped before logging**.
  * Every call to `test_r2_connection`, `configure_r2`, `disconnect_r2`, `set_upload_target`, and `delete_video` writes an `AuditEvent` record.

---

## 2. Testing Plan (Phase 1)

| Layer | Test Cases & Verification Method |
| :--- | :--- |
| **Unit (`SecretCipher`)** | 1. Encrypt -> decrypt roundtrip succeeds; mutating `context` (AAD), `nonce`, or 1 bit of ciphertext returns explicit AEAD error.<br>2. Startup validator rejects `NoopDevCipher` when non-dev mode is enabled. |
| **Security / SSRF (`reqwest` Resolver)** | 3. Mock DNS resolver returning `169.254.169.254` or `::ffff:127.0.0.1` on second lookup (simulating DNS rebinding!) **must be blocked at TCP connect** before any HTTP bytes leave.<br>4. Verify webhook & R2 probe both enforce resolver. |
| **Edge Signing (`stream-api`)** | 5. `redirect_segments_to_public_url = true` with `S3PresignedGetSigner` returns `307` with presigned URL + `Cache-Control: private, no-store` for `.m4s`/`media.mp4`, while manifests still return `200`/`304` from API.<br>6. Verify signed URL expires cleanly and contains zero raw AWS/R2 secret key material (`X-Amz-Signature` only). |
| **Auth & Audit** | 7. Verify `PUT /v1/storage/r2` returns `401/403` without admin/bootstrap token when hardened, and writes immutable `audit_events` row (confirmed never containing `secret_access_key`) on success AND failure. |
| **Live EC2 + R2 E2E** | 8. Play R2-stored video from EC2 while watching `journalctl`: confirm browser fetches `master.m3u8` / `playlist.m3u8` from EC2, then fetches `media.mp4` byte ranges **directly from `*.r2.cloudflarestorage.com`** (EC2 serves **0 bytes** of video media!). |

---

## 3. Audit Plan (Phase 1 Gate)

* [ ] **Zero-Secret-Leak Audit:** Grep serialized JSON on disk (`data/r2-runtime.json`), DB tables (`audit_events`, `storage_profiles`), HTTP responses, `Debug` impls, and tracing logs — confirm zero plaintext credentials exist anywhere outside runtime process memory.
* [ ] **Egress Offload Audit:** Verify with `CountingStorage` / live browser Network tab that binary segment bytes served by API process drop to `0` when `presigned_redirect` edge mode is enabled.
* [ ] **SSRF Penetration Check:** Attempt `http://`, `169.254.169.254`, `127.0.0.1`, `[::1]`, `[::ffff:169.254.169.254]`, and DNS-rebinding host against both `/v1/storage/r2/test` and `webhook_url`. All must fail closed.
* [ ] **Auth Fail-Closed Audit:** Boot binary in hardened profile without auth/bootstrap token -> verify startup refuses insecure open admin control plane.
