const SESSION_KEY = 'stream_admin_console_session_v2';

export function el(id) {
  return document.getElementById(id);
}

export function escapeHtml(raw) {
  if (raw === null || raw === undefined) return '';
  return String(raw)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function isLoopbackHostname(hostname) {
  const host = String(hostname || '').toLowerCase();
  return host === 'localhost' || host === '127.0.0.1' || host === '::1' || host === '[::1]';
}

function getAllowedApiOrigins() {
  const origins = new Set();
  if (typeof window !== 'undefined' && Array.isArray(window.STREAM_ALLOWED_API_ORIGINS)) {
    for (const raw of window.STREAM_ALLOWED_API_ORIGINS) {
      try {
        origins.add(new URL(String(raw)).origin);
      } catch {
        // Ignore invalid allowlist entry.
      }
    }
  }
  if (typeof document !== 'undefined' && typeof document.querySelector === 'function') {
    const meta = document.querySelector('meta[name="stream-allowed-api-origins"]');
    const content = meta?.getAttribute?.('content') || '';
    for (const item of content.split(',')) {
      const trimmed = item.trim();
      if (!trimmed) continue;
      try {
        origins.add(new URL(trimmed).origin);
      } catch {
        // Ignore invalid allowlist entry.
      }
    }
  }
  return origins;
}

export function isTrustedApiOrigin(parsedUrl) {
  if (!parsedUrl) return false;
  const pageOrigin =
    typeof window !== 'undefined' && window.location ? String(window.location.origin || '') : '';
  if (!pageOrigin || pageOrigin === 'null') {
    return parsedUrl.protocol === 'https:' || isLoopbackHostname(parsedUrl.hostname);
  }
  let pageUrl;
  try {
    pageUrl = new URL(pageOrigin);
  } catch {
    return parsedUrl.protocol === 'https:' || isLoopbackHostname(parsedUrl.hostname);
  }
  if (parsedUrl.origin === pageUrl.origin) {
    return true;
  }
  if (isLoopbackHostname(parsedUrl.hostname) && isLoopbackHostname(pageUrl.hostname)) {
    return true;
  }
  if (parsedUrl.protocol !== 'https:') {
    return false;
  }
  return getAllowedApiOrigins().has(parsedUrl.origin);
}

export function normalizeBaseUrl(raw) {
  const trimmed = String(raw || '').trim();
  const fallback = typeof window !== 'undefined' && window.location ? window.location.origin : '';
  if (!trimmed) {
    return fallback;
  }
  let parsed;
  try {
    parsed = new URL(trimmed, fallback || undefined);
  } catch (err) {
    throw new Error(err?.message || 'Invalid API Base URL');
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error('API Base URL must use http:// or https://');
  }
  if (!isTrustedApiOrigin(parsed)) {
    throw new Error(
      `Untrusted cross-origin API Base URL (${parsed.origin}): use same-origin, loopback, or allowlisted https:// origin`
    );
  }
  return parsed.origin + parsed.pathname.replace(/\/+$/, '');
}

export function looksLikeJwt(token) {
  const parts = String(token || '').trim().split('.');
  return parts.length === 3 && parts.every((p) => p.length > 0);
}

export function parseJwtClaims(token) {
  const raw = String(token || '').trim();
  if (!looksLikeJwt(raw)) return null;
  try {
    const seg = raw.split('.')[1];
    const b64 = seg.replace(/-/g, '+').replace(/_/g, '/');
    const padded = b64 + '='.repeat((4 - (b64.length % 4)) % 4);
    let jsonStr;
    if (typeof atob === 'function') {
      const bin = atob(padded);
      const bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
      jsonStr = new TextDecoder().decode(bytes);
    } else if (typeof Buffer !== 'undefined') {
      jsonStr = Buffer.from(padded, 'base64').toString('utf8');
    } else {
      return null;
    }
    const parsed = JSON.parse(jsonStr);
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

export function getAuthTokenKind(token) {
  const raw = String(token || '').trim();
  if (!raw) return 'none';
  return parseJwtClaims(raw) ? 'jwt' : 'api_key_or_token';
}

export function buildAuthHeaders(token) {
  const t = String(token || '').trim();
  if (!t) return {};
  if (looksLikeJwt(t)) {
    return { Authorization: `Bearer ${t}` };
  }
  return {
    Authorization: `Bearer ${t}`,
    'X-Admin-Token': t,
  };
}

export function fmtDate(iso) {
  if (!iso || iso.startsWith('1970-01-01')) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString();
}

export async function copyText(text) {
  if (navigator.clipboard && navigator.clipboard.writeText) {
    await navigator.clipboard.writeText(text);
    return true;
  }
  return false;
}

export function loadStoredSession() {
  try {
    const raw = sessionStorage.getItem(SESSION_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object') return null;
    const apiBase = normalizeBaseUrl(parsed.apiBase);
    if (Object.prototype.hasOwnProperty.call(parsed, 'token')) {
      sessionStorage.setItem(SESSION_KEY, JSON.stringify({ apiBase }));
    }
    // Admin tokens remain strictly in-memory; only the non-secret apiBase preference is restored.
    return {
      apiBase,
      token: '',
    };
  } catch {
    return null;
  }
}

export function saveStoredSession(remember, apiBase, _token) {
  if (!remember) {
    clearStoredSession();
    return;
  }
  try {
    const normalizedBase = normalizeBaseUrl(apiBase);
    sessionStorage.setItem(SESSION_KEY, JSON.stringify({ apiBase: normalizedBase }));
  } catch {
    // Ignore storage quota errors.
  }
}

export function clearStoredSession() {
  try {
    sessionStorage.removeItem(SESSION_KEY);
  } catch {
    // Ignore.
  }
}

export class AdminApiClient {
  constructor(getSession, { onUnauthorized = null } = {}) {
    this.getSession = getSession;
    this.onUnauthorized = typeof onUnauthorized === 'function' ? onUnauthorized : null;
  }

  async request(method, path, body = null, { rawText = false } = {}) {
    const { apiBase, token } = this.getSession();
    const url = `${normalizeBaseUrl(apiBase)}${path}`;
    const headers = {
      'X-Requested-With': 'XMLHttpRequest',
      ...buildAuthHeaders(token),
    };
    let payload;
    if (body !== null && body !== undefined) {
      if (typeof body === 'string') {
        headers['Content-Type'] = 'application/yaml';
        payload = body;
      } else {
        headers['Content-Type'] = 'application/json';
        payload = JSON.stringify(body);
      }
    }
    const signal = typeof AbortSignal !== 'undefined' && typeof AbortSignal.timeout === 'function'
      ? AbortSignal.timeout(15000)
      : undefined;
    const res = await fetch(url, { method, headers, body: payload, signal });
    const text = await res.text();
    let parsed = null;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = null;
      }
    }
    if (!res.ok) {
      const msg =
        (parsed && (parsed.message || parsed.error)) ||
        text.trim() ||
        `HTTP ${res.status} ${res.statusText}`;
      const err = new Error(msg);
      err.status = res.status;
      if (res.status === 401 && typeof this.onUnauthorized === 'function') {
        try {
          this.onUnauthorized(err);
        } catch {
          // Never mask the original 401 error if the hook throws.
        }
      }
      throw err;
    }
    return rawText ? text : parsed;
  }

  whoami() {
    return this.request('GET', '/v1/admin/auth/whoami');
  }
  getAuthPolicy() {
    return this.request('GET', '/v1/admin/auth/policy');
  }
  updateAuthPolicy(payload) {
    return this.request('PUT', '/v1/admin/auth/policy', payload);
  }
  listApiKeys() {
    return this.request('GET', '/v1/admin/auth/keys');
  }
  createApiKey(payload) {
    return this.request('POST', '/v1/admin/auth/keys', payload);
  }
  revokeApiKey(id) {
    return this.request('DELETE', `/v1/admin/auth/keys/${encodeURIComponent(id)}`);
  }

  getOverview() {
    return this.request('GET', '/v1/admin/overview');
  }
  listJobs(status = '', limit = 100) {
    const q = new URLSearchParams();
    if (status) q.set('status', status);
    q.set('limit', String(limit));
    return this.request('GET', `/v1/admin/jobs?${q.toString()}`);
  }
  retryJob(id) {
    return this.request('POST', `/v1/admin/jobs/${encodeURIComponent(id)}/retry`, {});
  }
  cancelJob(id) {
    return this.request('POST', `/v1/admin/jobs/${encodeURIComponent(id)}/cancel`, {});
  }

  getStorageStatus() {
    return this.request('GET', '/v1/storage/status');
  }
  listStorageProfiles() {
    return this.request('GET', '/v1/storage/profiles');
  }
  upsertStorageProfile(id, payload) {
    return this.request('PUT', `/v1/storage/profiles/${encodeURIComponent(id)}`, payload);
  }
  patchStorageSettings(id, payload) {
    return this.request('PATCH', `/v1/storage/profiles/${encodeURIComponent(id)}/settings`, payload);
  }
  testStorageProfile(id) {
    return this.request('POST', `/v1/storage/profiles/${encodeURIComponent(id)}/test`, {});
  }
  verifyPlayback(id, origin) {
    return this.request(
      'POST',
      `/v1/storage/profiles/${encodeURIComponent(id)}/verify-playback`,
      { origin }
    );
  }
  setDefaultStorage(id) {
    return this.request('POST', `/v1/storage/profiles/${encodeURIComponent(id)}/default`, {});
  }
  deleteStorageProfile(id) {
    return this.request('DELETE', `/v1/storage/profiles/${encodeURIComponent(id)}`);
  }

  getRuntimePolicy() {
    return this.request('GET', '/v1/admin/runtime-policy');
  }
  batchManifests(payload, query = '') {
    const suffix = query ? `?${query}` : '';
    return this.request('POST', `/v1/admin/manifests/batch${suffix}`, payload);
  }
  getManifestYaml() {
    return this.request('GET', '/v1/admin/manifest', null, { rawText: true });
  }
  getBlueprint(target, query = '') {
    const suffix = query ? `?${query}` : '';
    return this.request('GET', `/v1/admin/blueprints/${encodeURIComponent(target)}${suffix}`);
  }
  listRevisions() {
    return this.request('GET', '/v1/admin/manifest/revisions');
  }
  rollbackManifest(version) {
    return this.request('POST', `/v1/admin/manifest/rollback/${encodeURIComponent(version)}`, {});
  }
  listAuditEvents(limit = 100) {
    return this.request('GET', `/v1/audit/events?limit=${limit}`);
  }

  listUploads(status = '', limit = 100) {
    const q = new URLSearchParams();
    if (status) q.set('status', status);
    q.set('limit', String(limit));
    return this.request('GET', `/v1/admin/uploads?${q.toString()}`);
  }
  abortUpload(id) {
    return this.request('POST', `/v1/admin/uploads/${encodeURIComponent(id)}/abort`, {});
  }
  listVideos(status = '', limit = 100) {
    const q = new URLSearchParams();
    if (status) q.set('status', status);
    q.set('limit', String(limit));
    return this.request('GET', `/v1/admin/videos?${q.toString()}`);
  }
  getVideoTimeline(id) {
    return this.request('GET', `/v1/admin/videos/${encodeURIComponent(id)}/timeline`);
  }
  listWorkers(limit = 100) {
    return this.request('GET', `/v1/admin/workers?limit=${encodeURIComponent(limit)}`);
  }
  listDeletions(status = '', limit = 100) {
    const q = new URLSearchParams();
    if (status) q.set('status', status);
    q.set('limit', String(limit));
    return this.request('GET', `/v1/admin/deletions?${q.toString()}`);
  }
  retryDeletion(id) {
    return this.request('POST', `/v1/admin/deletions/${encodeURIComponent(id)}/retry`, {});
  }
  listOutbox(status = '', limit = 100) {
    const q = new URLSearchParams();
    if (status) q.set('status', status);
    q.set('limit', String(limit));
    return this.request('GET', `/v1/admin/webhooks/outbox?${q.toString()}`);
  }
  replayOutbox(id) {
    return this.request('POST', `/v1/admin/webhooks/outbox/${encodeURIComponent(id)}/replay`, {});
  }
  getDiagnosticsLogs({ limit = 100, level = '', video_id = '', job_id = '', upload_id = '', worker_id = '' } = {}) {
    const q = new URLSearchParams();
    q.set('limit', String(limit));
    if (level) q.set('level', level);
    if (video_id) q.set('video_id', video_id);
    if (job_id) q.set('job_id', job_id);
    if (upload_id) q.set('upload_id', upload_id);
    if (worker_id) q.set('worker_id', worker_id);
    return this.request('GET', `/v1/diagnostics/logs?${q.toString()}`);
  }

  listQuotas() {
    return this.request('GET', '/v1/admin/quotas');
  }
  getQuota(tenantId) {
    const encoded = String(tenantId || '').trim() === '*' ? '*' : encodeURIComponent(String(tenantId || '').trim());
    return this.request('GET', `/v1/admin/quotas/${encoded}`);
  }
  upsertQuota(tenantId, payload) {
    const encoded = String(tenantId || '').trim() === '*' ? '*' : encodeURIComponent(String(tenantId || '').trim());
    return this.request('PUT', `/v1/admin/quotas/${encoded}`, payload);
  }
  deleteQuota(tenantId) {
    const encoded = String(tenantId || '').trim() === '*' ? '*' : encodeURIComponent(String(tenantId || '').trim());
    return this.request('DELETE', `/v1/admin/quotas/${encoded}`);
  }
}
