# 11 — Software Engineer Demo Implementation: End-to-End Application Guide

If you are a software engineer building a full-stack video application (e.g., an LMS, creator platform, or SaaS video product) on top of **Video Streaming Service**, this step-by-step walkthrough shows **how to wire backend auth/quotas, browser direct-to-S3 uploads, webhook handlers, and private adaptive HLS playback** cleanly without triggering common integration traps.

---

## Integration Architecture Overview

```mermaid
sequenceDiagram
  participant Browser as "React / SPA Client"
  participant IdP as "Cognito / OIDC IdP"
  participant CP as "Control Plane (us-east-1)"
  participant S3 as "Object Storage (S3 / R2)"
  participant WK as "stream-worker"
  participant AppBE as "Your Product Webhook API"
  participant PB as "Playback Plane (stream-playback)"

  Browser->>IdP: "1. Authenticate (PKCE / SRP)"
  IdP-->>Browser: "RS256 JWT (tenant_id + roles)"
  Browser->>CP: "2. POST /v1/videos (upload_strategy: presigned)"
  CP-->>Browser: "{ video_id, upload_id, upload_method, presigned_put }"
  Browser->>S3: "3. Direct PUT binary (zero API proxy load)"
  Browser->>CP: "4. POST /v1/uploads/{upload_id}/complete"
  CP-->>WK: "5. Enqueue -> claim job -> encode -> upload CMAF"
  CP->>AppBE: "6. POST webhook (video.ready + HMAC signature)"
  Browser->>CP: "7. GET /v1/videos/{id} (returns playback_token)"
  Browser->>PB: "8. GET /streams/{id}/master.m3u8?token=..."
  PB-->>Browser: "Multivariant + signed S3 GET segments"
  Browser->>S3: "9. Direct byte-range segment fetches"
```

---

## Step 1: Bootstrap Platform Quotas & Storage Check (One-Time Setup)

Run as an administrator using `X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN` (or `streamctl`):

```bash
# 1. Set safe global default quotas so no single tenant starves worker queues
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

# 2. Verify storage connectivity and CORS for your React app origin
curl -fsS -X POST "https://api.example.com/v1/storage/profiles/local/verify-playback" \
  -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"origin":"https://app.example.com"}'
```

---

## Step 2: Configure Authentication (`OIDC` or Scoped App Keys)

### Pattern A: Direct Browser Auth via OIDC (Cognito / Auth0 / Keycloak)
When the browser calls `stream-control-plane` directly:
- Set `STREAM_AUTH__MODE=oidc`, `STREAM_AUTH__OIDC_JWKS_URI`, `STREAM_AUTH__JWT_ISSUER`, `STREAM_AUTH__JWT_AUDIENCE`, and `STREAM_AUTH__OIDC_TENANT_CLAIM` (e.g. `"custom:tenant_id"`).
- **Security Best Practice:** Hold JWTs in **React memory** (never `localStorage`), and emit `"roles": ["uploader"]` (or `"viewer"`) in the token claims. Do **not** poll `/v1/admin/auth/whoami` from non-admin browser sessions (returns `403`).

### Pattern B: Backend-for-Frontend (BFF) Proxy Using API Keys (`api_key` mode)
If your existing backend already manages sessions/cookies:
1. Create a scoped uploader key per tenant via `POST /v1/admin/auth/keys`:
   ```bash
   curl -fsS -X POST "https://api.example.com/v1/admin/auth/keys" \
     -H "X-Admin-Token: $ADMIN_BOOTSTRAP_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{"name":"acme-bff","roles":["uploader"],"tenant_id":"acme"}'
   ```
2. Your backend receives `sk_live_...`, stores it in server secrets, calls `POST /v1/videos` on behalf of the logged-in user, and returns **only** the short-lived `presigned_put.url` (or `playback_token`) to the browser!

---

## Step 3: Browser Direct-to-S3 Upload With Progress & Resume (TypeScript)

> Notice these critical API invariants built into the demo uploader below:
> - `Idempotency-Key` uses compact `1..=128` printable ASCII chars (`vss-...`), never long/non-ASCII raw filenames.
> - Inspect `created.upload_method` dynamically (`presigned`, `multipart_presigned`, or `tus`) — because IAM-role S3 deployments without static env keys transparently fall back from `multipart_presigned` to `tus`.
> - Never forward your API `Authorization: Bearer` header to S3 `presigned_put.url`.

```typescript
export interface UploadInitResponse {
  video_id: string;
  upload_id: string;
  upload_method: 'presigned' | 'multipart_presigned' | 'tus';
  upload_url: string;
  presigned_put?: { url: string };
  complete_url?: string;
}

export async function uploadVideoToPlatform(
  apiBaseUrl: string,
  bearerToken: string,
  file: File,
  title: string,
  onProgress: (pct: number) => void,
): Promise<string> {
  // Compact Idempotency-Key strictly within 1..=128 printable ASCII chars
  const idempotencyKey = `vss-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
  const safeFp = `${file.name.replace(/[^\x20-\x7E]/g, '_').slice(0, 180)}:${file.size}:${file.lastModified}`;

  const initRes = await fetch(`${apiBaseUrl}/v1/videos`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${bearerToken}`,
      'Content-Type': 'application/json',
      'Idempotency-Key': idempotencyKey,
    },
    body: JSON.stringify({
      title: title || file.name,
      filename: file.name,
      size_bytes: file.size,
      content_type: file.type || 'video/mp4',
      upload_strategy: 'presigned', // Works up to 5 GiB with IAM roles
      upload_fingerprint: safeFp,
    }),
  });
  if (!initRes.ok) throw new Error(`Init failed (${initRes.status}): ${await initRes.text()}`);
  const created = (await initRes.json()) as UploadInitResponse;

  if (created.upload_method === 'presigned' && created.presigned_put?.url) {
    // 1. PUT directly to S3/R2 (zero proxy load, NO Authorization header to S3)
    await new Promise<void>((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      xhr.open('PUT', created.presigned_put!.url, true);
      xhr.upload.onprogress = (ev) => {
        if (ev.lengthComputable) onProgress(Math.round((ev.loaded / ev.total) * 95));
      };
      xhr.onload = () => (xhr.status >= 200 && xhr.status < 300 ? resolve() : reject(new Error(`S3 ${xhr.status}`)));
      xhr.onerror = () => reject(new Error('S3 upload network error'));
      xhr.send(file);
    });

    // 2. Finalize upload & queue transcode job
    const doneRes = await fetch(`${apiBaseUrl}/v1/uploads/${encodeURIComponent(created.upload_id)}/complete`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${bearerToken}`, 'Content-Type': 'application/json' },
      body: '{}',
    });
    if (!doneRes.ok) throw new Error(`Finalize failed (${doneRes.status})`);
    onProgress(100);
    return created.video_id;
  }

  if (created.upload_method === 'tus') {
    const chunkBytes = 8 * 1024 * 1024;
    for (let offset = 0; offset < file.size; offset += chunkBytes) {
      const slice = file.slice(offset, Math.min(file.size, offset + chunkBytes));
      const patchRes = await fetch(`${apiBaseUrl}/v1/uploads/${encodeURIComponent(created.upload_id)}`, {
        method: 'PATCH',
        headers: {
          Authorization: `Bearer ${bearerToken}`,
          'Tus-Resumable': '1.0.0',
          'Upload-Offset': String(offset),
          'Content-Type': 'application/offset+octet-stream',
        },
        body: slice,
      });
      if (!patchRes.ok && patchRes.status !== 204) throw new Error(`TUS PATCH ${patchRes.status}`);
      onProgress(Math.round((Math.min(file.size, offset + chunkBytes) / file.size) * 100));
    }
    return created.video_id;
  }

  throw new Error(`Unhandled upload_method: ${created.upload_method}`);
}
```

---

## Step 4: Verify Signed Webhooks in Your Application Backend (Node.js)

Instead of tight-polling `GET /v1/videos/{id}` forever from your backend, pass `"webhook_url": "https://app.example.com/webhooks/video"` on creation and verify HMAC signatures (`{timestamp}.{raw_body}`):

```typescript
import crypto from 'node:crypto';
import express from 'express';

const app = express();
const WEBHOOK_SECRET = process.env.STREAM_WEBHOOK_SECRET!;

app.post('/webhooks/video', express.raw({ type: 'application/json' }), (req, res) => {
  const ts = req.header('x-stream-timestamp') ?? '';
  const sig = req.header('x-stream-signature') ?? '';
  const rawBody: Buffer = req.body;

  const expected =
    'sha256=' +
    crypto
      .createHmac('sha256', WEBHOOK_SECRET)
      .update(`${ts}.${rawBody.toString('utf8')}`)
      .digest('hex');

  if (sig.length !== expected.length || !crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expected))) {
    return res.status(401).send('invalid signature');
  }

  const event = JSON.parse(rawBody.toString('utf8'));
  // Handle event.event === 'video.ready' | 'video.failed'
  console.log('Video event:', event.event, event.video_id);
  return res.status(200).json({ received: true });
});
```

---

## Step 5: Poll List & Play Private HLS Streams Against `stream-playback`

Remember:
- `GET /v1/videos` returns items keyed by **`id`** (not `video_id`).
- Route `/streams/{id}/master.m3u8` to **`playbackBaseUrl`** (`stream-playback`), NOT Control Plane!
- Never trigger `hls.loadSource()` again when background polling fetches a newer `playback_token`:

```typescript
import Hls from 'hls.js';

export interface VideoSummary {
  id: string; // Note: `id`, NOT `video_id`!
  title: string | null;
  status: 'uploading' | 'queued' | 'processing' | 'ready' | 'failed' | 'deleting';
  progress_pct: number;
  playback_token?: string;
}

export function attachPrivatePlayer(
  videoEl: HTMLVideoElement,
  playbackBaseUrl: string,
  videoId: string,
  playbackToken: string,
): Hls | null {
  const masterUrl = `${playbackBaseUrl}/streams/${encodeURIComponent(videoId)}/master.m3u8?token=${encodeURIComponent(playbackToken)}`;

  if (Hls.isSupported()) {
    const hls = new Hls({
      enableWorker: true,
      xhrSetup: (xhr) => {
        // Direct presigned S3/CDN segment requests work cleanly without cross-origin cookies
        xhr.withCredentials = false;
      },
    });
    hls.loadSource(masterUrl);
    hls.attachMedia(videoEl);
    return hls;
  }

  if (videoEl.canPlayType('application/vnd.apple.mpegurl')) {
    videoEl.src = masterUrl;
  }
  return null;
}
```

---

## Step 6: Production Pre-Launch Verification Checklist

1. **Test Quota & Cross-Tenant Guards:** Verify Tenant A gets `404` on Tenant B's `/streams/{id}/master.m3u8` and `403` on Tenant B's `DELETE /v1/videos/{id}`.
2. **Test Unsigned Direct URL Suppression:** With `allow_public_streams = false`, verify `GET /v1/videos/{id}` returns `"direct_hls_url": null`.
3. **Test Multi-Worker Parallelism:** Upload 4 concurrent videos and verify `/v1/admin/workers` shows jobs spread cleanly across replicas (`active_jobs <= max_concurrent_jobs`).
4. **Verify Dead-Letter & Webhook Replay:** Simulate webhook downtime (`503`), inspect `GET /v1/admin/webhooks/outbox`, and replay via `POST /v1/admin/webhooks/outbox/{id}/replay`.
