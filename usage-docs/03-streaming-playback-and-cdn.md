# 03 — Streaming Playback, Zero-Hop Delivery, Edge Signing & ABR Guide

This document explains how manifests, CMAF segments, thumbnails, AES-128 encryption keys, CDN signing, 3-plane ingress routing, and adaptive bitrate player config work at runtime.

---

## 1. Playback & Player Endpoints

| Endpoint | Method | Owned By (3-Plane Mode) | Purpose | Caching |
| :--- | :--- | :--- | :--- | :--- |
| `/streams/{id}/master.m3u8` | `GET` | `stream-playback` | HLS multivariant master playlist (`?profiles=360p,720p` filter optional; `?token=` auth optional). | `public, max-age=300` (if public) or token-bounded `private` |
| `/streams/{id}/manifest.mpd` | `GET` | `stream-playback` | MPEG-DASH MPD (`404` when `has_dash = false`). | Same as above |
| `/streams/{id}/encryption.key` | `GET` | `stream-playback` | 16-byte raw AES-128 decryption key. | **`private, no-store, max-age=0`** (`Pragma: no-cache`, `Vary: Origin, Authorization, Cookie, X-API-Key, X-Playback-Token`) |
| `/streams/{id}/{*path}` | `GET` | `stream-playback` | Variant playlists (`v_720p/playlist.m3u8`), init/media segments (`media.mp4`, `init.mp4`, `seg_00001.m4s`), `poster.jpg`, `sprite.jpg`, `storyboard.vtt`. | Dynamic based on delivery & signing mode (see §3) |
| `/v1/videos/{id}/abr-config` | `GET` | `stream-playback` | JSON ABR player tuning (`strategy`, `default_bandwidth_bps`, `min_buffer_secs`, `max_buffer_secs`, `direct_segment_uris`, sorted `renditions`). | `private, max-age=30` |
| `/v1/videos/{id}/playback-session` | `POST` | `stream-control-plane` / `stream-playback` | Mints an `HttpOnly`, `SameSite=Lax` signed cookie (`stream_pb`, with `; Secure` on non-loopback HTTPS) scoped to `/streams/{id}` so browser players work without repeating `?token=` in query strings. | `no-store` |
| `/watch/{id}` | `GET` | `stream-playback` | `307 Temporary Redirect` to `/?video={id}` (opens built-in HTML5/HLS player page). | `no-store` |

> **Critical 3-Plane Ingress & Studio UI Routing Rule:**
> - In 3-plane mode, `stream-control-plane` **excludes `/streams/*` (including `/streams/*/encryption.key`) and `/watch/*`** (returning `404`), and ONLY `stream-playback` serves `/streams/*`.
> - Therefore, `stream-control-plane` and `stream-playback` **must share identical `STREAM_MASTER_KEY` / `[kms]` and signing secrets**, while `GET /v1/videos` returns relative paths (`"hls_url": "/streams/{id}/master.m3u8"`) and Studio UI (`/`) requests them on its own origin (`window.location.origin`).
> - **Required Load Balancer / Reverse Proxy Routing (ALB / Nginx / Ingress):**
>   1. Route `/streams/*`, `/watch/*`, `/v1/videos/*/abr-config` -> `stream-playback` (priority 1)
>   2. Route everything else (`/v1/*`, `/admin/*`, `/`) -> `stream-control-plane` (default)
> - Note: `/streams/*/encryption.key` carries `Cache-Control: private, no-store, max-age=0` (`Pragma: no-cache`), so CDN edges must not cache it even though `/streams/*` routes to `stream-playback`.
> - If deploying Control Plane and Playback on **separate hostnames** (without a shared reverse proxy), custom frontend SPAs must prepend `PLAYBACK_BASE_URL` to `hls_url` / `dash_url` instead of calling the Control Plane origin for manifests!

### Example `GET /v1/videos/{id}/abr-config` & `POST /v1/videos/{id}/playback-session`
```bash
# Request ABR player hints + rendition ladder
curl -fsS "https://playback.example.com/v1/videos/${VIDEO_ID}/abr-config?token=${PB_TOKEN}"
```
```json
{
  "video_id": "01a25bec-15f2-7097-91e5-f09b91f8ace8",
  "strategy": "youtube_balanced",
  "default_bandwidth_bps": 8000000,
  "min_payload_sample_bytes": 65536,
  "min_buffer_secs": 8,
  "max_buffer_secs": 30,
  "direct_segment_uris": true,
  "renditions": [
    { "profile_name": "360p", "width": 640, "height": 360, "bitrate_kbps": 800, "codec": "h264", "playlist_url": "/streams/.../v_360p/playlist.m3u8" },
    { "profile_name": "1080p", "width": 1920, "height": 1080, "bitrate_kbps": 5000, "codec": "h264", "playlist_url": "/streams/.../v_1080p/playlist.m3u8" }
  ]
}
```
```bash
# Mint HttpOnly playback cookie (same-origin or HTTPS cross-site)
curl -fsS -c cookies.txt -X POST "https://playback.example.com/v1/videos/${VIDEO_ID}/playback-session" \
  -H "Authorization: Bearer $TOKEN"
# Response: 200 OK { "video_id": "...", "expires_in_secs": 3600 } + Set-Cookie: stream_pb=...; Path=/streams/...; HttpOnly; SameSite=Lax
```

### Private Playback Channels & Query Token Redaction
When `auth.allow_public_streams = false`, `/streams/{id}/*` and `/v1/videos/{id}/abr-config` authorize callers via (in precedence order):
1. `X-Playback-Token: <playback_token>` header
2. `Cookie: __Secure-stream_pb=<tok>` or `stream_pb=<tok>` (issued by `POST /v1/videos/{id}/playback-session`)
3. `?token=<playback_token>` query parameter (propagated automatically onto relative child playlist/init/key/sprite URIs post-cache, and redacted in `TraceLayer` spans as `token=REDACTED`)
4. Standard `Authorization: Bearer` or `X-API-Key` credentials

> **Browser `hls.js` Cross-Origin & Strict CSP Guide:**
> 1. If the SPA and Playback ALB run on **distinct HTTP domains** (e.g. local test without HTTPS), browsers do not send cross-origin `HttpOnly` cookies and `withCredentials = true` breaks CORS if preflight headers are strict. Pass `?token=${playback_token}` on `master.m3u8` (or send `X-Playback-Token` — permitted in CORS `Access-Control-Allow-Headers`) with `xhr.withCredentials = false` so child playlists automatically inherit `?token=` and direct presigned S3 segment GETs receive **no** extra credentials or headers.
> 2. Never re-run `hls.loadSource(...)` when background polling fetches a fresh `playback_token` from `GET /v1/videos` — key your player lifecycle on `(videoId, status === 'ready')` only.
> 3. Built-in strict CSP includes `worker-src 'self' blob:` so `hls.js` transmuxing Web Workers start without browser CSP errors; reverse proxies terminating headers should forward the server CSP or include `worker-src 'self' blob:`.
> 4. Forward `X-Forwarded-Proto` (or RFC 7239 `Forwarded: proto=https`) strictly from `[server].trusted_proxies` CIDRs so HSTS, `__Secure-stream_pb` cookie `; Secure` flags, and callback URLs resolve accurately without header spoofing.

### Optional Query Parameters & Delivery Rate Limiting on Stream Endpoints
- `?token=<signed_token>`: Required on private streams when callers omit Cookie / `X-Playback-Token` / `Authorization` headers.
- `?profiles=360p,720p` (on `master.m3u8` only): Filters multivariant variants and `#EXT-X-I-FRAME-STREAM-INF` entries to requested rungs (max 256 bytes / 16 profiles; returns `400 Validation` if 0 profiles match).
- **Stream Delivery Burst Rate Limiter:** Configured at startup via `[server].streams_rate_limit_rps` (default `0` disabled) and `[server].streams_rate_limit_burst` (default `300`) on `stream-playback` / `stream-server`, enforcing per-client-IP token-bucket protection across `/streams/{id}/*` (`429 Too Many Requests` with `Retry-After: 1`).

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
   - `"proxy"` → **Hard lock.** Never rewrites playlist URLs to CDN and never `307` redirects. All chunks stream through the Playback/Control API.
   - `"presigned"` → Forces bucket presigned GET URLs (`PresignedGet`).
   - `"public_url"` → Forces CDN `public_base_url` delivery (`direct` in playlist if `direct_segment_uris = true`, else `307` redirect).
   - `"auto"` or `null` → Follows global `RuntimePolicy` (`abr_player` + `edge_delivery`) and `[storage]` config.
2. **Global `abr_player.direct_segment_uris` (Default: `true`):**
   - **`true` (Zero-Hop Mode — Recommended for Production Scale):**
     - Variant media playlists (`v_*/playlist.m3u8`) and `storyboard.vtt` embed short-lived **signed segment/init/sprite URLs** directly inside the playlist response.
     - Example child playlist when `edge_signing_mode = "presigned_get"` (`single_file` CMAF byte-range):
       ```m3u8
       #EXTM3U
       #EXT-X-VERSION:6
       #EXT-X-TARGETDURATION:3
       #EXT-X-PLAYLIST-TYPE:VOD
       #EXT-X-MAP:URI="https://s3.us-east-1.amazonaws.com/bucket/videos/01a25.../cmaf/v_360p/media.mp4?X-Amz-Algorithm=AWS4-HMAC-SHA256&...",BYTERANGE="873@0"
       #EXTINF:2.000,
       #EXT-X-BYTERANGE:25098@1109
       https://s3.us-east-1.amazonaws.com/bucket/videos/01a25.../cmaf/v_360p/media.mp4?X-Amz-Algorithm=AWS4-HMAC-SHA256&...
       ```
     - **Important Security & MPEG-DASH Signing Invariants:**
       - `master.m3u8` and `manifest.mpd` stay pointed at Playback/Control Plane whenever dynamic signing is active, and `#EXT-X-KEY` lines (`URI="/streams/{id}/encryption.key"`) are **never rewritten or sent to CDN**.
       - For **MPEG-DASH (`manifest.mpd`) with prefix signing** (`cloudfront_prefix`), `<BaseURL>https://cdn.example.com/videos/{id}/cmaf/</BaseURL>` stays **query-free** (RFC 3986 §5.2.2) so `shaka-player` and `dash.js` do not drop or mis-resolve query tokens during relative URL resolution; signed policy parameters (`?Policy=...&Signature=...&Key-Pair-Id=...`) are attached directly to `<SegmentTemplate initialization= media=>`, `sourceURL`, and nested segment-level `<BaseURL>` elements post-cache.
       - Setting `manifest_mode = "live_sliding_window"` switches FFmpeg HLS fallback packaging to `-hls_playlist_type event` (`"vod"` for `ManifestMode::Vod`).
   - **`false` (Strict Per-Chunk Gate Mode):**
     - Playlists keep relative paths (`/streams/{id}/v_720p/media.mp4` or `seg_00001.m4s`).
     - Every chunk request hits Playback auth/tenant/token checks first, then either returns `307 Temporary Redirect` (when `redirect_segments_to_public_url = true`) or proxies bytes through API (`false`).

### Supported `edge_signing_mode` Values

| Mode | Scope & Mechanism | CDN Cacheable? | Requirements |
| :--- | :--- | :--- | :--- |
| `cloudfront_prefix` | Generates CloudFront **Custom Policy** on `https://<cdn>/videos/<id>/cmaf/*` (`Policy=...&Signature=...&Key-Pair-Id=...`) with expiry quantized to `cloudfront_prefix_bucket_secs` (`supports_prefix_signing() == true`). | **Yes!** Every viewer in the same time bucket gets the exact same `Policy` & `Signature` (`Cache-Control: private, max-age=min(ttl/4, bucket, 30)`). | `cloudfront_key_pair_id`, `cloudfront_private_key_pem`, `public_base_url`. |
| `cloudfront_signed_url` | Per-object CloudFront Canned Policy (`Expires`, `Signature`, `Key-Pair-Id`). Does not emit prefix queries. | Per-request unique (`Cache-Control: private, no-store`). | `cloudfront_key_pair_id`, `cloudfront_private_key_pem`, `public_base_url`. |
| `cloudflare_hmac` | HMAC-SHA256 per-URL token (`?exp=<unix>&sig=<hex>`) signed individually on each media URI (`supports_prefix_signing() == false`). | Per-request unique (`Cache-Control: private, no-store`). | `edge_hmac_secret` + `public_base_url` (and Cloudflare Worker verifier). |
| `presigned_get` | Native object-store SigV4 / GCS V4 / Azure SAS presigned GET per unique segment/sprite. | No (`private, no-store`). | S3/R2/GCS/AzBlob storage backend. |
| `none` | Unsigned direct `public_base_url` (or `307` without signature). | Yes (long `max-age`). | `public_base_url` (public CDN/edge). |
| `auto` | Uses HMAC if `edge_hmac_secret` set, else CloudFront RSA if PEM set, else `NoopEdgeUrlSigner`. | Depends on active signer. | — |

### Signed URL TTL Precedence
Effective `signed_url_ttl_secs` (`15..=3600` validated via policy/API) is resolved in order:
1. `StorageProfile.signed_url_ttl_secs` (per-bucket/tenant override)
2. `RuntimePolicy.edge_delivery.signed_url_ttl_secs` (live cluster policy)
3. `[storage].signed_url_ttl_secs` (TOML/env startup default: `300`)

### Cache Safety Guarantees
- `BoundedManifestCache` **only stores raw/unsigned templates** — never signed URLs.
- Whenever dynamic signing is active, `streams` signs unique URIs per request, computes a fresh `ETag` over the final response body, and bounds `Cache-Control`.
- Storyboard cues (`sprite.jpg#xywh=0,0,160,90`) always place signed query params **before** `#xywh=...`.
- Mutating `RuntimePolicy` or `StorageProfile` immediately invokes `manifest_cache.invalidate_all()` locally and across cluster peers via `ClusterControlBus`.

---

## 3. Per-Video AES-128 Encryption Behavior

When `media_defaults.encryption_mode = "aes128"`:
1. Workers derive a 16-byte content key deterministically from `STREAM_MASTER_KEY` (falling back to `jwt_hs256_secret`) and package playlists with `#EXT-X-KEY:METHOD=AES-128,URI="/streams/{id}/encryption.key"` (uses HLS MPEG-TS `.ts` segments; `"cenc_clear_key"` is unsupported and rejected).
2. Right before transitioning the video to `ready`, the worker records `encryption_mode = "aes128"` (or `"none"`) directly on that `videos` row.
3. `GET /streams/{id}/encryption.key` checks the video's own `encryption_mode` first:
   - Video marked `"none"` → **always returns `404 Not Found`** even if global policy switches to `"aes128"`.
   - Video marked `"aes128"` → **always serves `200 OK` 16-byte key** even if global policy switches back to `"none"`.

---

## 4. ABR Encoding Profiles

Built-in profiles in `stream-core` (`transcoder.profiles` / `media_defaults.profiles`):

| Name | Max Resolution | CRF | Max Bitrate (kbps) | VBV Bufsize (kbps) | Audio (kbps) | Codec |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `360p` | `640x360` | `24` | `800` | `1600` | `128` | `h264` |
| `480p` | `854x480` | `23` | `1400` | `2800` | `128` | `h264` |
| `720p` | `1280x720` | `22` | `2800` | `5600` | `128` | `h264` |
| `1080p` | `1920x1080` | `21` | `5000` | `10000` | `128` | `h264` |
| `1440p` | `2560x1440` | `20` | `9000` | `18000` | `128` | `h264` |
| `2160p` | `3840x2160` | `19` | `18000` | `36000` | `128` | `h264` |

The ABR ladder planner filters out rungs taller than the uploaded source video's orientation-aware display dimensions while ensuring at least one fallback rung when source height is below 360p.
