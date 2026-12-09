# 04 — Authentication, RBAC, Multi-Tenancy & Security Guide

Every control-plane and playback boundary supports hot-reloadable authentication, multi-tenant isolation, RBAC role enforcement, and hardened production guards.

---

## 1. Authentication Modes (`[auth].mode` & DB Auth Policy)

| Mode | How Callers Authenticate | Best For |
| :--- | :--- | :--- |
| `disabled` | Unauthenticated (`allow_public_streams` / bootstrap token can still protect admin routes). | Local development & isolated trusted VPC testing only. |
| `api_key` | Static keys (`[[auth.api_keys]]`) or dynamic SHA-256 hashed DB keys (`/v1/admin/auth/keys`) passed in `Authorization: Bearer <key>` or `X-API-Key: <key>`. | Backend-to-backend integrations, service accounts, per-tenant SDKs. |
| `jwt` | HMAC-SHA256 signed JWT (`Authorization: Bearer <jwt>`) verified against `jwt_hs256_secret` (`>= 32` bytes), optional `jwt_issuer` & `jwt_audience`, requiring valid `exp` (and `nbf`). | Customer backends minting short-lived user tokens. |
| `oidc` | Asymmetric **RS256** JWT fetched & verified from `oidc_jwks_uri` (cached with cooldown-throttled `kid` rotation refresh). | Cognito, Auth0, Okta, Keycloak, Google Workspace, Entra ID. |

### Admin Bootstrap Token (`X-Admin-Token` / Bearer)
When `[security].admin_bootstrap_token` is set, presenting it in `X-Admin-Token: <token>` or `Authorization: Bearer <token>` authenticates the caller as `bootstrap-admin` (role `["admin"]`), allowing initial setup of `auth/policy` and DB `auth/keys` without restarting.

---

## 2. RBAC Roles & Permissions

| Role | Access Scope |
| :--- | :--- |
| `admin` | Full global cluster access: manifests, runtime policy, storage profiles (global & all tenants), auth policy, API key management, jobs retry/cancel, overview, audit logs, cross-tenant video access. |
| `operator` | Inspect cluster `/v1/admin/overview`, list/retry/cancel jobs, `whoami`, plus write access to videos/uploads within their `tenant_id`. Cannot mutate manifests, global storage, or security policies. |
| `uploader` (`writer` alias) | Upload/create/delete videos and manage uploads/BYOS profiles scoped to their own `tenant_id`. Cannot access `/v1/admin/*` routes. |
| `viewer` | Read-only access to videos and private streams scoped to their own `tenant_id`. Rejected with `403 Forbidden` on uploads/deletes/storage mutations. |

### Tenant Isolation Rules
- Every video, upload session, and BYOS storage profile can carry a `tenant_id`.
- Non-admin callers (`scope.is_admin() == false`) must carry a `tenant_id`.
  - Stream delivery (`/streams/{id}/*`, `/v1/videos/{id}/abr-config`) hides cross-tenant videos behind **`404 Not Found`** (prevents resource ID enumeration).
  - Control-plane operations on another tenant's resource or global storage profile return **`403 Forbidden`**.

---

## 3. Private Playback Credentials (`X-Playback-Token`, Signed Cookie, `?token=...`)

When `allow_public_streams = false`:
- `VideoResponse` suppresses unsigned `direct_hls_url` and `direct_dash_url` (`null`) so raw CDN/origin URLs cannot leak past access checks.
- When `playback_signing_secret` is configured (`>= 32` bytes), `GET /v1/videos` and `GET /v1/videos/{id}` return `playback_token` scoped strictly to that `video_id`.
- Callers can authenticate stream requests cleanly via `POST /v1/videos/{id}/playback-session` (sets `HttpOnly` `stream_pb` cookie scoped to `/streams/{id}`, with `; Secure` on non-loopback HTTPS independent of origin HSTS settings), via `X-Playback-Token`, or via `?token=<playback_token>` (propagated onto relative child manifests post-cache and redacted in `TraceLayer` spans).
- Cache headers automatically clamp private token responses (`private, max-age=<min(remaining_token_ttl, intended_ttl)>` with `Vary: Origin, Cookie, X-Playback-Token`, or `private, no-store`).

---

## 4. Access-Control Admin Endpoints (`/v1/admin/auth/*`)

### `GET /v1/admin/auth/whoami`
Returns caller identity, active auth mode, `principal`, `roles`, `tenant_id`, and UI capability booleans (`manage_security`, `manage_storage`, `manage_manifests`, `manage_jobs`, `upload_media`).

### `GET /v1/admin/auth/policy` & `PUT /v1/admin/auth/policy`
Hot-reloads authentication across all cluster pods (`ClusterEvent::AuthPolicyChanged`).

`PUT /v1/admin/auth/policy` JSON Parameters:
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
| `clear_jwt_hs256_secret` | `bool` | Optional | `false` | Explicitly clears stored JWT secret. |
| `clear_playback_signing_secret` | `bool` | Optional | `false` | Explicitly clears stored playback secret. |

### `GET /v1/admin/auth/keys`, `POST /v1/admin/auth/keys`, `DELETE /v1/admin/auth/keys/{id}`
`POST /v1/admin/auth/keys` JSON Parameters:
| Field | Type | Required | Default | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `name` | `String` | **Required** | — | Descriptive label (`"prod-ci"`, `"tenant-acme-uploader"`). |
| `roles` | `Vec<String>` | **Required** (`>= 1` role) | — | Non-empty list from `"admin"`, `"operator"`, `"uploader"`, `"writer"`, `"viewer"`. Empty/missing fails validation (`400`). |
| `tenant_id` | `Option<String>` | Optional | `None` (global) | Required scope for tenant-isolated keys. |
| `ttl_days` | `Option<u32>` | Optional | Never expires | Key expiration in days from creation. |

Response prints `key` / `secret` **once only** (`sk_live_...`); only SHA-256 hashes are persisted. Revoking via `DELETE /v1/admin/auth/keys/{id}` evicts caches across the cluster immediately via `ClusterEvent::ApiKeyRevoked`.

---

## 5. Per-Tenant Quotas & Admission Ceilings (`/v1/admin/quotas*`)

Admins and operators can inspect live tenant consumption (`GET /v1/admin/quotas`, `GET /v1/admin/quotas/{tenant_id}`), while admins can enforce per-tenant or wildcard `"*"` global default quotas via `PUT /v1/admin/quotas/{tenant_id}` and `DELETE /v1/admin/quotas/{tenant_id}` (or declaratively via `kind: TenantQuota` in `streamstudio.io/v1alpha2` manifests):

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

1. **Set `STREAM_MASTER_KEY`** (`>= 32` random bytes) and keep `security.allow_plaintext_dev_secrets = false`.
2. **Isolate Control Plane traffic:** Set `security.admin_listen_addr = "127.0.0.1:9090"` (or private VPC SG IP) and `security.public_expose_admin = false`. The public listener then returns `404` on `/admin/*`, `/v1/admin/*`, `/v1/storage/*`, `/v1/audit/events`, and `/v1/diagnostics/logs`.
3. **Restrict CORS:** Set `[server].cors_allowed_origins = ["https://app.yourdomain.com"]`.
4. **Enable `security.hardened = true`** so startup (and persisted DB auth policy reloads) enforces authenticated data-plane access (unless `allow_unauthenticated_ingest = true`), active rate limiting (unless `allow_unmetered_hardened = true`), non-wildcard CORS with auth, authenticated admin routes, and encrypted secrets.
5. **Lock private endpoints:** Keep `storage.allow_private_endpoints = false` and `webhooks.allow_private_urls = false` to prevent SSRF probing of cloud metadata (`169.254.169.254`) or internal VPC services.
