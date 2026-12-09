# 03 — Streaming Playback, Zero-Hop Delivery, Edge Signing & ABR Guide

This document explains how manifests, CMAF segments, thumbnails, AES-128 encryption keys, CDN signing, and adaptive bitrate player config work at runtime.

---

## 1. Playback & Player Endpoints

| Endpoint | Method | Purpose | Caching |
| :--- | :--- | :--- | :--- |
| `/streams/{id}/master.m3u8` | `GET` | HLS multivariant master playlist (`?profiles=360p,720p` filter optional; `?token=` auth optional). | `public, max-age=300` (if public) or token-bounded `private` |
| `/streams/{id}/manifest.mpd` | `GET` | MPEG-DASH MPD (`404` when `has_dash = false`). | Same as above |
| `/streams/{id}/encryption.key` | `GET` | 16-byte raw AES-128 decryption key. **Always served by Control Plane.** | **`private, no-store, max-age=0`** (`Pragma: no-cache`) |
| `/streams/{id}/{*path}` | `GET` | Variant playlists (`v_720p/prog_index.m3u8`), init/media segments (`init.mp4`, `seg_00001.m4s`), `poster.jpg`, `sprite.jpg`, `storyboard.vtt`. | Dynamic based on delivery & signing mode (see §3) |
| `/v1/videos/{id}/abr-config` | `GET` | JSON ABR player tuning (`strategy`, `default_bandwidth_bps`, `min_buffer_secs`, `max_buffer_secs`, `direct_segment_uris`, sorted `renditions`). | `private, max-age=30` |
| `/v1/videos/{id}/playback-session` | `POST` | Mints an `HttpOnly`, `SameSite=Lax` signed cookie (`stream_pb`, with `; Secure` on non-loopback HTTPS) scoped to `/streams/{id}` so browser players work without repeating `?token=` in query strings. | `no-store` |
| `/watch/{id}` | `GET` | `307 Temporary Redirect` to `/?video={id}` (opens built-in HTML5/HLS player page). | `no-store` |

### Private Playback Channels & Query Token Redaction
When `auth.allow_public_streams = false`, `/streams/{id}/*` and `/v1/videos/{id}/abr-config` authorize callers via (in precedence order):
1. `X-Playback-Token: <playback_token>` header
2. `Cookie: __Secure-stream_pb=<tok>` or `stream_pb=<tok>` (issued by `POST /v1/videos/{id}/playback-session`)
3. `?token=<playback_token>` query parameter (when used, relative child playlist/init/key/sprite URIs automatically propagate `?token=` post-cache, and HTTP request tracing redacts `token=...` including percent-encoded variants to `token=REDACTED`)
4. Standard `Authorization: Bearer` or `X-API-Key` credentials

### Optional Query Parameters & Delivery Rate Limiting on Stream Endpoints
- `?token=<signed_token>`: Required on private streams when callers omit Cookie / `X-Playback-Token` / `Authorization` headers.
- `?profiles=360p,720p` (on `master.m3u8` only): Filters multivariant variants and `#EXT-X-I-FRAME-STREAM-INF` entries to requested rungs (max 256 bytes / 16 profiles; returns `400 Validation` if 0 profiles match).
- **Stream Delivery Burst Rate Limiter:** Configured at startup via `[server].streams_rate_limit_rps` (default `0` disabled) and `[server].streams_rate_limit_burst` (default `300`) on `stream-playback` / `stream-server`, enforcing per-client-IP token-bucket protection across `/streams/{id}/*` (`429 Too Many Requests` with `Retry-After: 1`). (Manifest edits on `RuntimePolicy.playback_plane` validate bounds and emit a warning that restarting `stream-playback` processes is required to reconfigure rate limiters.)

### Readiness & Status Codes
- Ready: `200 OK` (or `206 Partial Content` on HTTP `Range` requests, `304 Not Modified` on matching `If-None-Match` `ETag`, `307 Temporary Redirect` when configured for edge redirect)
- Uploading / Queued / Processing: `202 Accepted` with `Retry-After: 2` and `{ video_id, status, progress_pct, stage_detail }`
- Failed: `422 Unprocessable Entity` (`processing_failed`)
- Deleting / Deleted / Unauthorized tenant: `404 Not Found` (prevents tenant enumeration)

---

## 2. How Segment Delivery Works (`direct_segment_uris` + `EdgeSigningMode` + Storage Profile)

You have **full live control** over the performance vs. per-chunk revocation trade-off via `RuntimePolicy.abr_player`, `RuntimePolicy.edge_delivery`, and per-profile `StorageProfile.edge_delivery`.

### Resolution Precedence
1. **Profile `edge_delivery` Override (if set on the video's storage profile):**
   - `"proxy"` → **Hard lock.** Never rewrites playlist URLs to CDN and never `307` redirects. All chunks stream through the Control Plane API.
   - `"presigned"` → Forces bucket presigned GET URLs (`PresignedGet`).
   - `"public_url"` → Forces CDN `public_base_url` delivery (`direct` in playlist if `direct_segment_uris = true`, else `307` redirect).
   - `"auto"` or `null` → Follows global `RuntimePolicy` (`abr_player` + `edge_delivery`) and `[storage]` config.
2. **Global `abr_player.direct_segment_uris` (Default: `true`):**
   - **`true` (Zero-Hop Mode — Recommended for Production Scale):**
     - Variant media playlists (`v_*/prog_index.m3u8`) and `storyboard.vtt` embed short-lived **signed segment/init/sprite URLs** directly inside the playlist response.
     - Players hit CDN / S3 / R2 directly for every `.m4s` chunk with **0ms API redirect hops**.
     - **Note on MPEG-DASH (`manifest.mpd`):** Dynamic per-object/prefix signing rewrites HLS variant playlists (`.m3u8`) and `storyboard.vtt`; when dynamic signing is active, `manifest.mpd` serves Control Plane URIs (using `307` redirects when `redirect_segments_to_public_url = true`), whereas unsigned public CDN (`edge_signing_mode = "none"`, or `"auto"` with no signer) rewrites both HLS `master.m3u8` and DASH `manifest.mpd` to `public_base_url`.
     - **Important Security Invariant:** `master.m3u8` and `manifest.mpd` stay pointed at Control Plane whenever dynamic signing is active, and `#EXT-X-KEY` lines (`URI="/streams/{id}/encryption.key"`) are **never rewritten or sent to CDN**.
   - **`false` (Strict Per-Chunk Gate Mode):**
     - Playlists keep Control Plane paths (`/streams/{id}/v_720p/seg_00001.m4s`).
     - Every chunk request hits Control Plane auth/tenant/token checks first, then either returns `307 Temporary Redirect` (when `redirect_segments_to_public_url = true`) or proxies bytes through API (`false`).

### Supported `edge_signing_mode` Values

| Mode | Scope & Mechanism | CDN Cacheable? | Requirements |
| :--- | :--- | :--- | :--- |
| `cloudfront_prefix` | Generates CloudFront **Custom Policy** on `https://<cdn>/videos/<id>/cmaf/*` (`Policy=...&Signature=...&Key-Pair-Id=...`) with expiry quantized to `cloudfront_prefix_bucket_secs`. | **Yes!** Every viewer in the same time bucket gets the exact same `Policy` & `Signature` (`Cache-Control: private, max-age=min(ttl/4, bucket, 30)`). | `cloudfront_key_pair_id`, `cloudfront_private_key_pem`, `public_base_url`. |
| `cloudfront_signed_url` | Per-object CloudFront Canned Policy (`Expires`, `Signature`, `Key-Pair-Id`). | Per-request unique (`Cache-Control: private, no-store`). | `cloudfront_key_pair_id`, `cloudfront_private_key_pem`, `public_base_url`. |
| `cloudflare_hmac` | HMAC-SHA256 per-URL token (`?exp=<unix>&sig=<hex>`). | Per-request unique (`Cache-Control: private, no-store`). | `edge_hmac_secret` + `public_base_url` (and edge Worker verifier). |
| `presigned_get` | Native object-store SigV4 / GCS V4 / Azure SAS presigned GET per unique segment/sprite. | No (`private, no-store`). | S3/R2/GCS/AzBlob storage backend. |
| `none` | Unsigned direct `public_base_url` (or `307` without signature). | Yes (long `max-age`). | `public_base_url` (public CDN/edge). |
| `auto` | Uses HMAC if `edge_hmac_secret` set, else CloudFront RSA if PEM set, else `NoopEdgeUrlSigner` (startup rejects explicit CloudFront/HMAC modes or `redirect_segments_to_public_url` without required signing keys/URLs). | Depends on active signer. | — |

### Signed URL TTL Precedence
Effective `signed_url_ttl_secs` (`15..=3600` validated via policy/API) is resolved in order:
1. `StorageProfile.signed_url_ttl_secs` (per-bucket/tenant override)
2. `RuntimePolicy.edge_delivery.signed_url_ttl_secs` (live cluster policy)
3. `[storage].signed_url_ttl_secs` (TOML/env startup default: `300`)

### Cache Safety Guarantees
- `BoundedManifestCache` **only stores raw/unsigned templates** — never signed URLs.
- Whenever dynamic signing is active, `streams.rs` signs unique URIs per request, computes a fresh `ETag` over the final response body (preventing stale `304 Not Modified` carrying old timestamps), and bounds `Cache-Control`.
- Storyboard cues like `sprite.jpg#xywh=0,0,160,90` always place signed query params **before** `#xywh=...`.
- Mutating `RuntimePolicy` or `StorageProfile` immediately invokes `manifest_cache.invalidate_all()` locally and across cluster peers via `ClusterControlBus`.

---

## 3. Per-Video AES-128 Encryption Behavior

When `media_defaults.encryption_mode = "aes128"`:
1. Workers derive a 16-byte content key deterministically from `STREAM_MASTER_KEY` (falling back to `jwt_hs256_secret`) and package playlists with `#EXT-X-KEY:METHOD=AES-128,URI="/streams/{id}/encryption.key"` (uses HLS MPEG-TS `.ts` segments; `"cenc_clear_key"` is unsupported and rejected).
2. Right before transitioning the video to `ready`, the worker records `encryption_mode = "aes128"` (or `"none"`) directly on that `videos` row.
3. `GET /streams/{id}/encryption.key` checks the video's own `encryption_mode` first:
   - Video marked `"none"` → **always returns `404 Not Found`** even if global policy switches to `"aes128"`.
   - Video marked `"aes128"` → **always serves `200 OK` 16-byte key** even if global policy switches back to `"none"`.
   - Legacy `NULL` rows fall back to global policy, then perform a bounded check on the video's stored variant playlist for `#EXT-X-KEY:METHOD=AES-128`.

---

## 4. ABR Encoding Profiles

Built-in profiles in `stream-core` (`transcoder.profiles` / `media_defaults.profiles`):

| Name | Max Resolution | CRF | Max Bitrate (kbps) | VBV Bufsize (kbps) | Audio (kbps) | Codec |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `360p` | `640x360` | `23` | `800` | `1600` | `96` | H.264 |
| `480p` | `854x480` | `23` | `1400` | `2800` | `128` | H.264 |
| `720p` | `1280x720` | `22` | `2800` | `5600` | `128` | H.264 |
| `1080p` | `1920x1080` | `21` | `5000` | `10000` | `128` | H.264 |
| `1440p` | `2560x1440` | `20` | `9000` | `18000` | `128` | H.264 |
| `2160p` | `3840x2160` | `19` | `18000` | `36000` | `128` | H.264 |

The ABR ladder planner automatically filters out rungs taller than the uploaded source video's display height (no pointless upscaling) while ensuring at least one fallback rung when source height is below 360p.
