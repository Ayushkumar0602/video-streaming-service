# 04 — Authentication, RBAC, Multi-Tenancy & Security Guide

Every control-plane and playback boundary supports hot-reloadable authentication, multi-tenant isolation, RBAC role enforcement, and hardened production guards.

---

## 1. Authentication Modes (`[auth].mode` & DB Auth Policy)

| Mode | How Callers Authenticate | Exact Token / Claim Parsing Rules |
| :--- | :--- | :--- |
| `disabled` | Unauthenticated (`allow_public_streams` / bootstrap token can still protect admin routes). | Rejected on hardened boot unless `allow_unauthenticated_ingest = true`. |
| `api_key` | Static keys (`[[auth.api_keys]]`) or dynamic SHA-256 hashed DB keys (`/v1/admin/auth/keys`) passed in `Authorization: Bearer <key>` or `X-API-Key: <key>`. | Resolves `tenant_id` and `roles` directly from key record. `X-Tenant-ID` is ignored for tenant-scoped keys. |
| `jwt` | HMAC-SHA256 signed JWT (`Authorization: Bearer <jwt>`) verified against `jwt_hs256_secret` (`>= 32` bytes), optional `jwt_issuer` & `jwt_audience`, requiring valid `exp` (and `nbf`). | Reads tenant from `oidc_tenant_claim` (default `"tenant_id"`) and roles from `"roles": [...]` array or `"role": "..."` string. |
| `oidc` | Asymmetric **RS256** JWT fetched & verified from `oidc_jwks_uri` (cached 300s with 10s cooldown on `kid` rotation miss). | Reads tenant from `oidc_tenant_claim` (e.g. `"custom:tenant_id"` for Cognito ID tokens) and roles from **`"roles"` (`Vec<String>`)** or **`"role"` (`String`)**. **Note:** Cognito's default `"cognito:groups"` claim is NOT automatically parsed into RBAC roles unless an IdP pre-token lambda emits `"roles"`; use `admin_bootstrap_token` or custom `"roles"` claim for admin access. |

### Admin Bootstrap Token (`X-Admin-Token` or `Authorization: Bearer`)
When `[security].admin_bootstrap_token` is set, presenting it via `X-Admin-Token: <token>` **or** `Authorization: Bearer <token>` authenticates the caller as `"principal": "bootstrap-admin"` with `"roles": ["admin"]` regardless of `auth.mode` (even when `auth.mode = "oidc"` or `"jwt"`).

---

## 2. RBAC Roles & Permissions

Allowed role strings (normalized lowercase): `"admin"`, `"operator"`, `"uploader"`, `"writer"` (alias for `"uploader"`), `"viewer"`.

| Role | Access Scope |
| :--- | :--- |
| `admin` | Full global cluster access: manifests, runtime policy, storage profiles (global & all tenants), auth policy, API key management, jobs retry/cancel, overview, audit logs, cross-tenant video access. |
| `operator` | Inspect cluster `/v1/admin/overview`, `/v1/admin/auth/whoami`, list/retry/cancel jobs, plus write access to videos/uploads within their `tenant_id`. Cannot mutate manifests, global storage, or security policies. |
| `uploader` (`writer` alias) | Upload/create/delete videos and manage uploads/BYOS profiles scoped to their own `tenant_id`. Cannot access `/v1/admin/*` routes (`403 Forbidden`). |
| `viewer` | Read-only access to videos and private streams scoped to their own `tenant_id`. Rejected with `403 Forbidden` on uploads/deletes/storage mutations and `/v1/admin/*`. |

### Tenant Isolation Rules
- Every video, upload session, and BYOS storage profile can carry a `tenant_id`.
- **Global Admin vs. Tenant-Scoped Admin:** Only a **global admin** (`roles` contains `"admin"` **and** `tenant_id` is absent/`null`, verified via `TenantScope::is_global_admin()`) can read or mutate cross-tenant videos, uploads, or global storage profiles. A **tenant-scoped admin** (`roles: ["admin"]` with `tenant_id: Some("acme")`) is strictly isolated to `"acme"`'s resources and cannot read/delete other tenants' assets or list/delete global profiles.
- Non-admin callers (`scope.is_admin() == false`) must carry a `tenant_id` claim/scope.
  - Stream delivery (`/streams/{id}/*`, `/v1/videos/{id}/abr-config`) hides cross-tenant videos behind **`404 Not Found`** (prevents resource ID enumeration).
  - Control-plane operations on another tenant's resource or global storage profile return **`403 Forbidden`**.
- **Audit Attribution & Diagnostics Scrubbing:** Control-plane audit events record `actor_subject` (`sub` claim, key subject, `"bootstrap-admin"`, or tenant fallback) and resolve `source_ip` solely from trusted proxy hops matching `[server].trusted_proxies` (`ConnectInfo` + right-to-left `X-Forwarded-For`). Diagnostic ring logs scrub `Cookie`, `Set-Cookie`, `Authorization` (`Bearer`/`Basic`), `X-API-Key`, and `stream_pb=` tokens automatically before buffering.

---

## 3. Private Playback Credentials (`X-Playback-Token`, Signed Cookie, `?token=...`)

When `allow_public_streams = false`:
- `VideoResponse` suppresses unsigned `direct_hls_url` and `direct_dash_url` (`null`) so raw CDN/origin URLs cannot leak past access checks.
- When `playback_signing_secret` is configured (`>= 32` bytes), `GET /v1/videos` and `GET /v1/videos/{id}` return `playback_token` (`<exp_unix>.<hex_hmac_sha256>`) scoped strictly to that `video_id`.
- Callers can authenticate stream requests cleanly via `POST /v1/videos/{id}/playback-session` (sets `HttpOnly` `stream_pb` cookie scoped to `/streams/{id}`), via `X-Playback-Token`, or via `?token=<playback_token>` (propagated onto relative child manifests post-cache and redacted in `TraceLayer` spans).

---

## 4. Access-Control Admin Endpoints (`/v1/admin/auth/*`)

### `GET /v1/admin/auth/whoami`
Requires `admin` or `operator` role (returns `403 Forbidden` for `uploader`/`viewer` or Cognito users without `"roles"`). Example response:
```json
{
  "authenticated": true,
  "mode": "oidc",
  "is_bootstrap_admin": true,
  "principal": "bootstrap-admin",
  "roles": ["admin"],
  "tenant_id": null,
  "allow_public_streams": false,
  "public_expose_admin": true,
  "permissions": {
    "manage_security": true,
    "manage_storage": true,
    "manage_manifests": true,
    "manage_jobs": true,
    "upload_media": true
  }
}
```

### `GET /v1/admin/auth/policy` & `PUT /v1/admin/auth/policy`
Hot-reloads authentication across all cluster pods (`ClusterEvent::AuthPolicyChanged`):
```bash
curl -fsS -X PUT "https://api.example.com/v1/admin/auth/policy" \
  -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "mode": "oidc",
    "allow_public_streams": false,
    "playback_token_ttl_secs": 3600,
    "jwt_issuer": "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_XXXX",
    "jwt_audience": "YOUR_CLIENT_ID",
    "oidc_jwks_uri": "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_XXXX/.well-known/jwks.json",
    "oidc_tenant_claim": "custom:tenant_id"
  }'
```

| Field | Type | Required | Default | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `mode` | `String` | **Required** | — | `"disabled"`, `"api_key"`, `"jwt"`, or `"oidc"`. |
| `allow_public_streams` | `bool` | Optional | `true` | `false` requires Bearer/API key or signed `?token=` on streams. |
| `playback_token_ttl_secs` | `u64` | Optional | `3600` | Signed playback URL token lifetime. |
| `jwt_issuer` | `Option<String>` | Optional | `None` | Expected JWT `iss` claim. |
| `jwt_audience` | `Option<String>` | Optional | `None` | Expected JWT `aud` claim. |
| `oidc_jwks_uri` | `Option<String>` | Conditional (`oidc`) | `None` | HTTPS OIDC JWKS URI. |
| `oidc_tenant_claim` | `Option<String>` | Optional | `None` (uses `"tenant_id"` at runtime) | Custom claim key for tenant ID. |
| `jwt_hs256_secret` | `Option<String>` | Conditional (`jwt`) | Keeps existing | Write-only secret (`>= 32` bytes). Encrypted at rest with `STREAM_MASTER_KEY`. |
| `playback_signing_secret` | `Option<String>` | Optional | Keeps existing | Write-only HMAC key (`>= 32` bytes). |
| `clear_jwt_hs256_secret` / `clear_playback_signing_secret` | `bool` | Optional | `false` | Explicitly clears stored secret. |

### `GET /v1/admin/auth/keys`, `POST /v1/admin/auth/keys`, `DELETE /v1/admin/auth/keys/{id}`
```bash
curl -fsS -X POST "https://api.example.com/v1/admin/auth/keys" \
  -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"acme-uploader","roles":["uploader"],"tenant_id":"acme-prod","ttl_days":30}'
```
Response prints `key` / `secret` **once only** (`sk_live_...`); only SHA-256 hashes are persisted. Revoking via `DELETE /v1/admin/auth/keys/{id}` evicts caches across the cluster immediately via `ClusterEvent::ApiKeyRevoked`. *(Note: `sk_live_...` keys are evaluated when `auth.mode = "api_key"`.)*

---

## 5. Per-Tenant Quotas & Admission Ceilings (`/v1/admin/quotas*`)

```bash
# Set wildcard default quota for all tenants + inspect effective policy
curl -fsS -X PUT "https://api.example.com/v1/admin/quotas/*" \
  -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "max_storage_bytes": 107374182400,
    "max_concurrent_uploads": 5,
    "max_active_jobs": 4,
    "max_video_duration_secs": 3600,
    "max_source_pixels": 8294400
  }'
```

| Field | Type | Enforcement Point | Description |
| :--- | :--- | :--- | :--- |
| `max_storage_bytes` | `Option<u64>` | `POST /v1/videos`, upload completion | Caps total active raw + packaged storage bytes per tenant. |
| `max_concurrent_uploads` | `Option<u32>` | `POST /v1/videos` | Caps simultaneous `uploading` sessions per tenant. |
| `max_active_jobs` | `Option<u32>` | Upload completion / queue dispatch | Caps concurrent `queued` + `running` transcode jobs per tenant. |
| `max_video_duration_secs` | `Option<u64>` | Worker `ffprobe` admission | Rejects source videos exceeding the duration ceiling (`failed` with quota error). |
| `max_source_pixels` | `Option<u64>` | Worker `ffprobe` admission | Rejects source frames whose `width * height` exceeds the pixel ceiling (e.g. `8294400` for 4K). |

> **Wildcard Fallback (`"*"`):** If a specific `tenant_id` has no custom row, admission checks automatically fall back to the `"*"` quota policy when defined. `GET /v1/admin/quotas/{tenant_id}` returns both `policy` (tenant-specific) and `effective_policy` (resolved after `"*"` fallback) alongside live `usage`.

---

## 6. Production Network Hardening Checklist

1. **Set `STREAM_MASTER_KEY`** (exact 64 hex chars or 32-byte base64) and keep `security.allow_plaintext_dev_secrets = false`.
2. **Isolate Control Plane traffic:** Set `security.admin_listen_addr = "127.0.0.1:9090"` (or private VPC SG IP) and `security.public_expose_admin = false`. The public listener then returns `404` on `/admin/*`, `/v1/admin/*`, `/v1/storage/*`, `/v1/audit/events`, and `/v1/diagnostics/logs`.
3. **Restrict CORS:** Set `[server].cors_allowed_origins = ["https://app.yourdomain.com"]`.
4. **Enable `security.hardened = true`** so startup (and persisted DB auth policy reloads) enforces authenticated data-plane access, active rate limiting (`rate_limit_rps > 0`), non-wildcard CORS with auth, authenticated admin routes, and encrypted secrets.
5. **Lock private endpoints:** Keep `storage.allow_private_endpoints = false` and `webhooks.allow_private_urls = false` to prevent SSRF probing of cloud metadata (`169.254.169.254`) or internal VPC services.
