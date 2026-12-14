# 05 — Storage Profiles, Multi-Cloud & Tenant BYOS Reference

The service supports cluster-shared external storage backends across **Cloudflare R2 (`r2`)**, **AWS S3 / S3-compatible (`s3`)**, **Google Cloud Storage (`gcs`)**, and **Azure Blob Storage (`azblob`)**, both globally and per-tenant (BYOS).

All credentials are **tested live** (Put/Get/Delete round-trip probe) and **AEAD-encrypted (`AES-256-GCM` via `STREAM_MASTER_KEY` or `[kms]`)** before persistence in `storage_profiles`, then hot-synced across API and playback pods via `ClusterControlBus`.

---

## 1. Supported Storage Providers & Endpoints

| `provider` | Endpoint Handling | Default Region | Notes |
| :--- | :--- | :--- | :--- |
| `r2` | Uses `endpoint` if given, or derives `https://<account_id>.r2.cloudflarestorage.com`. | `"auto"` | Provide either `endpoint` or `account_id`. Supports `multipart_presigned` + `presigned` + `presigned_get`. |
| `s3` | Uses explicit `endpoint` (MinIO/Spaces) or standard AWS S3 regional endpoint (`https://s3.<region>.amazonaws.com`). | Required / `"us-east-1"` | Supports AWS SigV4 presigned `GET`/`PUT` and `multipart_presigned`. |
| `gcs` | Uses Google Cloud Storage JSON/XML APIs or custom endpoint. | Optional / `"auto"` | Presigns V4 `GET`/`PUT` URLs for zero-hop delivery (`multipart_presigned` gracefully falls back to `tus`). |
| `azblob` | Azure Blob service endpoint (`https://<account>.blob.core.windows.net`). | Optional | Uses SharedKey SAS signatures; test browser CORS cleanly with `verify-playback`. |

---

## 2. Storage Profile Fields (`PUT /v1/storage/profiles/{id}`) & Complete Examples

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `id` | `String` (path / body) | **Required** | Path param | `[a-z0-9-_]+` (1–64 chars). Built-in backend IDs `"local"`, `"s3"`, `"azblob"`, `"gcs"`, and `"memory"` are globally reserved; `"r2"` is reserved against tenant-scoped profiles (only global legacy `"r2"` migration is allowed). |
| `tenant_id` | `Option<String>` | Optional | `None` (global) | Sets tenant BYOS owner. Non-admins are restricted to their own `tenant_id`. |
| `provider` | `String` | Optional | `"r2"` | `"r2"`, `"s3"`, `"gcs"`, or `"azblob"`. |
| `account_id` | `Option<String>` | Conditional | `None` | Cloudflare R2 account ID (required for `r2` if `endpoint` is omitted). |
| `endpoint` | `Option<String>` | Conditional | Auto-derived | Object store endpoint URL. SSRF-validated unless `allow_private_endpoints = true`. |
| `bucket` | `String` | **Required** | — | Bucket or Azure Blob container name. |
| `region` | `Option<String>` | Optional | `"auto"` / provider default | Cloud region (`"us-east-1"`, `"ap-south-1"`, `"auto"`, etc.). |
| `access_key_id` | `String` | **Required** on `PUT` | — | Access key ID / storage account name. Never returned unmasked in API responses. |
| `secret_access_key` | `String` | **Required** on `PUT` | — | Secret access key / SAS account key. Encrypted at rest; never exported. |
| `public_base_url` | `Option<String>` | Optional | `None` | CDN / custom domain serving this bucket (e.g. `"https://cdn.example.com"`). SSRF-validated. |
| `upload_mode` | `Option<String>` | Optional | `None` (client choice) | Per-profile ingest policy: `"direct_presigned"`, `"multipart_presigned"`, or `"proxy"`. |
| `edge_delivery` | `Option<String>` | Optional | `None` (runtime policy) | Per-profile delivery override: `"auto"`, `"public_url"`, `"presigned"`, or `"proxy"`. |
| `signed_url_ttl_secs` | `Option<u64>` | Optional | `None` (runtime policy) | Per-profile playback signed URL TTL (`15..=3600` seconds). |
| `delete_raw_after_ready` | `bool` | Optional | `false` | Set `true` to purge `videos/{id}/raw/` automatically after CMAF packaging succeeds. |
| `is_default_upload` | `bool` | Optional | `false` | Makes this profile the default upload destination for its scope (global or tenant). |
| `enabled` | `bool` | Optional | `true` | Disabled profiles fail new uploads/resolutions until re-enabled. |
| `expected_version` | `Option<i64>` (body or `?expected_version=`) | Optional | `None` | Optimistic CAS lock to guard concurrent updates (`409 Conflict` on mismatch). |

### Concrete Setup & Verification Workflow
```bash
# 1. Create / update tenant BYOS S3 profile (runs live Put/Get/Delete probe before saving)
curl -fsS -X PUT "https://api.example.com/v1/storage/profiles/acme-s3" \
  -H "Authorization: Bearer $ADMIN_OR_TENANT_WRITER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "tenant_id": "acme-prod",
    "provider": "s3",
    "bucket": "acme-media-us-east-1",
    "region": "us-east-1",
    "access_key_id": "AKIA...",
    "secret_access_key": "SECRET...",
    "upload_mode": "multipart_presigned",
    "edge_delivery": "presigned",
    "signed_url_ttl_secs": 300,
    "delete_raw_after_ready": true,
    "is_default_upload": true
  }'

# 2. Verify browser CORS OPTIONS + Range 206 playback (returns exact bucket CORS JSON if failing)
curl -fsS -X POST "https://api.example.com/v1/storage/profiles/acme-s3/verify-playback" \
  -H "Authorization: Bearer $ADMIN_OR_TENANT_WRITER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"origin": "https://app.example.com"}'
```

---

## 3. Non-Secret Profile Settings Update (`PATCH`)

Update delivery, upload mode, TTL, `public_base_url`, raw deletion, or enabled state **without re-submitting credentials**:

Endpoints (identical handler):
- `PATCH /v1/storage/profiles/{id}`
- `PATCH /v1/storage/profiles/{id}/settings`

```bash
curl -fsS -X PATCH "https://api.example.com/v1/storage/profiles/acme-s3/settings" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"signed_url_ttl_secs": 600, "delete_raw_after_ready": true}'
```

Accepted JSON fields (all optional — omitted fields preserve existing values; empty string clears `public_base_url`/`upload_mode`/`edge_delivery`):
- `provider`, `account_id`, `endpoint`, `bucket`, `region`, `public_base_url`, `upload_mode`, `edge_delivery`, `signed_url_ttl_secs` (`15..=3600`), `delete_raw_after_ready`, `is_default_upload`, `enabled`.

Authorization: Admins may patch any profile; non-admin callers with write role (`operator`, `uploader`, `writer`) may only patch profiles owned by their own `tenant_id` (`403 Forbidden` for `viewer` or cross-tenant callers).

---

## 4. Storage API Endpoints Quick Reference

| Method & Path | Auth Scope | Purpose |
| :--- | :--- | :--- |
| `GET /v1/storage/status` | Admin | Active primary backend, `active_upload_target`, `available_targets`, `presigned_targets`. |
| `GET /v1/storage/profiles` | Admin / Tenant | Lists profiles visible to caller (global bucket details are redacted for non-admin tenants). |
| `POST /v1/storage/profiles/test` | Admin / Tenant | Validates & runs live Put/Get/Delete connectivity probe on request body without saving. |
| `PUT /v1/storage/profiles/{id}` | Admin / Owner | Probes connectivity, encrypts secrets, saves profile (optional `?expected_version=`). Invalidates manifest cache. |
| `PATCH /v1/storage/profiles/{id}` / `/settings` | Admin / Owner | Updates non-secret settings without re-submitting secrets. Invalidates manifest cache. |
| `DELETE /v1/storage/profiles/{id}` | Admin / Owner | Deletes storage profile. Invalidates manifest cache. |
| `POST /v1/storage/profiles/{id}/default` | Admin / Owner | Atomically makes `{id}` the default upload target for global or tenant scope. |
| `POST /v1/storage/profiles/{id}/test` | Admin / Owner | Runs live Put/Get/Delete latency probe against an already-saved profile. |
| `POST /v1/storage/profiles/{id}/verify-playback` | Admin / Owner | Uploads temporary test probe, resolves active delivery/signing mode, executes browser-like `OPTIONS` CORS preflight + `GET Range: bytes=0-15`, reports failures and generates ready-to-paste bucket CORS JSON (`{ "origin": "https://app.example.com" }` body optional). |
| `POST /v1/storage/target` | Admin | Switches active global upload target (`{ "target": "local" | "<profile_id>" }`). |
| `PUT/DELETE /v1/storage/r2` & `POST /v1/storage/r2/test` | Admin | Legacy single-R2 endpoints (alias for profile ID `"r2"`). |
