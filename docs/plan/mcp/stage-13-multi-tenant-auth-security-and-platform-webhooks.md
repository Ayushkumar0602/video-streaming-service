# Stage 13: Multi-Tenant Auth, Platform Idempotency, Rate Limiting & Transactional Webhook Outbox

> **Goal:** Turn `stream-server` into a secure, production-ready B2B streaming microservice that any host application/platform can reliably attach to—enforcing tenant isolation, real API-Key / JWT authentication, upload idempotency, abuse rate-limiting, cursor pagination, and crash-proof transactional webhook delivery.

**Addresses Audit Flaws:** Flow E (`AllowAllAuthPolicy` hardcoded, unenforced `tenant_id` across CRUD & playback, `OFFSET` deep scan pagination, unpersisted best-effort webhooks, missing idempotency/rate limits/upload timeouts).

---

## 1. Why This Stage Unlocks Any External Platform Integration
When an external platform (LMS, SaaS, creator app, marketplace) attaches our service as its media engine:
1. **Tenant A must NEVER read, stream, or delete Tenant B's videos** (`403`/`404` boundary).
2. **Retrying `POST /v1/videos` after a network drop must NOT create duplicate videos or double-bill transcodes** (`Idempotency-Key`).
3. **Host apps rely on `video.ready` / `video.failed` webhooks to update their own DB**—if a worker crashes *after* marking a video Ready and *before* the HTTP webhook returns `200`, the host app stays stuck in "processing" forever unless webhooks use a persistent Outbox!

---

## 2. Architecture & SOLID Design

### Port Updates (`stream-core`)
- **`TenantScope` enforcement (`crates/stream-core/src/ports.rs`):**
  - Extend `AuthPolicy::authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope>` implementations:
    - `AllowAllAuthPolicy` (local dev default when `auth.mode = "disabled"`).
    - `ApiKeyAuthPolicy` (constant-time SHA-256 hash comparison against configured API keys mapping each key -> `tenant_id` & scopes).
    - `JwtAuthPolicy` (HS256 / RS256 JWKS validation extracting `sub`, `tenant_id` claim, roles, and optional playback scope).
  - Add pure policy check helper `authorize_tenant_access(scope: &TenantScope, resource_tenant: Option<&str>) -> CoreResult<()>` returning `CoreError::Forbidden` (or `NotFound` for strict non-enumeration on cross-tenant IDs!) cleanly.
- **`MetadataStore` Tenant Scoping & Cursor Pagination (`stream-core::ports`, `stream-metadata`):**
  - Update `list_videos` (or add `list_videos_scoped(tenant_id: Option<&str>, cursor: Option<&VideoCursor>, limit: u32)`) using keyset pagination `WHERE (created_at, id) < (?1, ?2) ORDER BY created_at DESC, id DESC LIMIT ?3`.
  - Keep `offset` backwards-compatible alongside new `?cursor=` & `?next_cursor=` fields in `ListVideosResponse`.
- **Signed Playback URLs for Private Tenant Streams:**
  - Support HMAC-SHA256 short-lived signed query tokens (`?token=...&exp=...`) on `/streams/{id}/*` validated by `StreamPlaybackAuth` cleanly without blocking browser `<video>` / `hls.js` / `shaka-player` CDN caching!

---

## 3. Detailed Implementation Tasks & Edge Cases

### Task 1: Config-Driven Auth & Strict Tenant Isolation (`stream-core`, `stream-api`, `stream-metadata`, `stream-server`)
- **Files:** `crates/stream-core/src/{config.rs,domain.rs,ports.rs}`, `crates/stream-api/src/auth.rs` (new), `crates/stream-api/src/routes/{uploads.rs,videos.rs,streams.rs,health.rs}`, `crates/stream-server/src/lib.rs`
- **Changes:**
  1. Add `[auth]` config block (`mode: "disabled" | "api_key" | "jwt"`, `api_keys`, `jwt_secret` / `jwks_url`, `allow_public_streams: bool`, `playback_signing_secret: Option<String>`).
  2. Enforce `scope.tenant_id` on:
     - `POST /v1/videos`: sets `asset.tenant_id` from verified `TenantScope` (rejecting spoofed `X-Tenant-Id` header unless caller holds admin role!).
     - `GET /v1/videos`: filters strictly to caller's `tenant_id` (`tenant_id = ?1`).
     - `GET /v1/videos/{id}`, `DELETE /v1/videos/{id}`, `HEAD/PATCH/PUT /v1/uploads/{upload_id}`, `GET /v1/diagnostics/logs`: verify ownership (`admin` role or matching `tenant_id`), returning `404` (avoiding cross-tenant UUID enumeration!) on mismatch.
     - `/streams/{id}/*`: allow either valid `AuthPolicy` tenant header OR valid HMAC playback token when `allow_public_streams = false`.
  3. Update `ReadyStatusCache` (`Stage 09`) to store `tenant_id` so fast-path cached playback checks ownership with **0 DB queries**!

### Task 2: Request Idempotency & Keyset Pagination (`stream-metadata`, `stream-api`)
- **Migration `0005_idempotency_and_outbox.sql`:**
  - `CREATE TABLE idempotency_keys (tenant_scope TEXT NOT NULL, key TEXT NOT NULL, request_hash TEXT NOT NULL, response_status INTEGER NOT NULL, response_body TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL, PRIMARY KEY (tenant_scope, key));`
- **Idempotency Behavior (`POST /v1/videos`):**
  - If `Idempotency-Key` header is supplied:
    - Hash request metadata (`filename`, `title`, `upload_length`, `profiles`).
    - Hit matching `(tenant_scope, key)` with same `request_hash` -> return cached `201 Created` JSON + `Idempotent-Replayed: true` without creating duplicate `VideoAsset` or storage handles!
    - Hit with *different* `request_hash` -> return `409 Conflict` / `422` (`idempotency_key_reused`).
    - Expire keys cleanly after `24h`.

### Task 3: Crash-Proof Transactional Webhook Outbox & API Rate Limiting (`stream-core`, `stream-metadata`, `stream-worker`, `stream-api`)
- **Transactional Outbox (`webhook_outbox` table):**
  - Columns: `id`, `video_id`, `event_type`, `target_url`, `payload_json`, `status ('pending'|'delivered'|'dead_letter')`, `attempts`, `next_attempt_at`, `last_error`, `created_at`.
  - When `PipelineOrchestrator::commit_ready_metadata` or failure marking transitions a video to `Ready` or `Failed` (and `webhook_url` is set), atomically insert the outbox event **inside the metadata commit flow**!
  - Dedicated lightweight `OutboxDispatcher` background loop (`worker` / `all` mode) claims due outbox rows, signs HMAC-SHA256 (`X-Stream-Signature` + replay `X-Stream-Timestamp`), delivers via `HttpWebhookNotifier`, and updates `attempts` / `next_attempt_at` with exponential backoff up to e.g. 8 attempts (`~15 min`) before moving to `dead_letter`.
- **Rate Limiting & Concurrency Backpressure (`stream-api/src/routes/mod.rs`):**
  - Per-tenant/IP token-bucket middleware (`control-plane`: e.g. 60 req/s burst, `uploads POST`: configurable quota) returning `429 Too Many Requests` + `Retry-After` cleanly without buffering huge bodies.

---

## 4. Verification & Success Criteria
- Cross-tenant test suite verifies Tenant A cannot `GET`, `DELETE`, `PATCH` upload, or stream Tenant B's `video_id`, while Admin role can inspect cleanly.
- `Idempotency-Key` concurrency test firing 5 simultaneous `POST /v1/videos` requests with the same key returns the exact same `video_id` / `upload_id` and creates exactly 1 DB row & 1 upload handle.
- Simulated worker crash immediately after `Ready` commit + restart proves `OutboxDispatcher` still delivers the HMAC-signed `video.ready` webhook on recovery.
- Signed playback token tests verify expired/tampered/`vid_other` tokens return `401/403` cleanly.
