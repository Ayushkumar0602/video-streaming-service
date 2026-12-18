import test from 'node:test';
import assert from 'node:assert/strict';

import {
  computePipelineHealthMetrics,
  escapeSvgText,
  fmtBytes,
  fmtDurationMs,
  renderPipelineFunnelSvg,
  renderStageTimingBarSvg,
  renderStorageGaugeSvg,
} from './components/charts.mjs';

test('escapeSvgText neutralizes HTML/SVG injection characters', () => {
  assert.equal(
    escapeSvgText('<script>alert("x")</script>'),
    '&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;',
  );
});

test('formatters format bytes and milliseconds human-readably', () => {
  assert.equal(fmtBytes(0), '0 B');
  assert.equal(fmtBytes(5 * 1024 * 1024), '5.0 MiB');
  assert.equal(fmtDurationMs(450), '450 ms');
  assert.equal(fmtDurationMs(12500), '12.5s');
  assert.equal(fmtDurationMs(125000), '2m 5s');
});

test('pipeline funnel and stage timing SVG charts render clean non-empty markup', () => {
  const metrics = computePipelineHealthMetrics({
    uploads: { active_sessions: 3 },
    queue: { queued: 4, running: 5 },
    zombie_leases: 2,
    videos: { ready: 10, failed: 1 },
  });
  assert.equal(metrics.zombies, 2);

  const funnelSvg = renderPipelineFunnelSvg({
    uploads: { active_sessions: 3 },
    queue: { queued: 4, running: 5 },
    zombie_leases: 2,
    videos: { ready: 10, failed: 1 },
  });
  assert.match(funnelSvg, /^<svg /);
  assert.match(funnelSvg, /Zombie Lease/);

  const timingHtml = renderStageTimingBarSvg({
    download: 1200,
    probe: 300,
    transcode: 9000,
    package: 800,
    upload: 2200,
  });
  assert.match(timingHtml, /Transcode/);
  assert.match(timingHtml, /Total 13\.5s/);

  const gauge = renderStorageGaugeSvg(2_000_000_000, 10_000_000_000);
  assert.match(gauge, /80% used/);

  // Extreme skew guarantees clamped non-negative <rect width> even after 4px floor stages accumulate
  const extremeTiming = renderStageTimingBarSvg({
    download: 1,
    probe: 1,
    transcode: 1_000_000,
    package: 1,
    upload: 1,
  });
  const widths = [...extremeTiming.matchAll(/<rect[^>]*width="(-?\d+)"/g)].map((m) => Number(m[1]));
  assert.ok(widths.length > 0 && widths.every((w) => w >= 0));
});

import fs from 'node:fs';
import vm from 'node:vm';
import { AdminApiClient, clearStoredSession, loadStoredSession, normalizeBaseUrl, saveStoredSession } from './api.js';
import { buildComputeBatchPayload, renderComputePolicy, submitComputePolicy } from './views/compute.js';

test('WEB-03 and WEB-01/04/05 security invariants hold across Admin and Studio UI', () => {
  const jobsJs = fs.readFileSync(new URL('./views/jobs.js', import.meta.url), 'utf8');
  const uploadsJs = fs.readFileSync(new URL('./views/uploads.js', import.meta.url), 'utf8');
  const diagJs = fs.readFileSync(new URL('./views/diagnostics.js', import.meta.url), 'utf8');
  for (const src of [jobsJs, uploadsJs, diagJs]) {
    assert.ok(!src.includes('operate_jobs'), 'legacy operate_jobs typo must not remain');
    assert.ok(src.includes('manage_jobs === true'), 'UI gating must fail closed on manage_jobs === true');
  }

  const accessJs = fs.readFileSync(new URL('./views/access.js', import.meta.url), 'utf8');
  assert.ok(accessJs.includes('CSS.escape'), 'acl-mode querySelector must escape policy.mode');

  assert.equal(normalizeBaseUrl('https://api.example.com///'), 'https://api.example.com');
  assert.throws(() => normalizeBaseUrl('javascript:alert(1)'), /http:\/\/ or https:\/\//);

  const indexHtml = fs.readFileSync(new URL('../../index.html', import.meta.url), 'utf8');
  assert.ok(!indexHtml.includes('cdn.jsdelivr.net'), 'Studio must load self-hosted vendor scripts');
  assert.ok(indexHtml.includes('vendor/hls.min.js'), 'vendored hls.js script missing');
  assert.ok(indexHtml.includes('vendor/shaka-player.compiled.min.js'), 'vendored shaka script missing');

  const studioAppJs = fs.readFileSync(new URL('../../app.js', import.meta.url), 'utf8');
  assert.ok(studioAppJs.includes('isApiOriginUrl(targetUrl)'), 'PUT upload must guard Authorization with isApiOriginUrl');
  assert.ok(studioAppJs.includes('sanitizeMediaCssUrl'), 'storyboard sprite CSS url must be sanitized');

  // Round-2: Studio apiFetch & probeEndpoint gate authHeaders with isApiOriginUrl
  const apiFetchMatch = studioAppJs.match(/async function apiFetch\([\s\S]*?\n  \}/);
  assert.ok(apiFetchMatch, 'apiFetch definition missing');
  assert.ok(apiFetchMatch[0].includes('isApiOriginUrl(url)'), 'apiFetch must gate authHeaders with isApiOriginUrl(url)');

  const probeMatch = studioAppJs.match(/async function probeEndpoint\([\s\S]*?\n  \}/);
  assert.ok(probeMatch, 'probeEndpoint definition missing');
  assert.ok(probeMatch[0].includes('isApiOriginUrl(url)'), 'probeEndpoint must gate authHeaders with isApiOriginUrl(url)');
  assert.ok(probeMatch[0].includes('redactTokenQuery(url)'), 'probeEndpoint must redact token query before setting dom.probeUrl');

  // Round-2: redactTokenQuery functional test + logEvent coverage
  const redactMatch = studioAppJs.match(/function redactTokenQuery\([\s\S]*?\n  \}/);
  assert.ok(redactMatch, 'redactTokenQuery helper missing in web/app.js');
  const redactFn = vm.runInNewContext(`(${redactMatch[0]})`, {});
  assert.equal(
    redactFn('https://cdn.example.com/streams/v1/master.m3u8?token=secret.jwt.tok&profiles=720p&Signature=abc123&signature=xyz#frag'),
    'https://cdn.example.com/streams/v1/master.m3u8?token=REDACTED&profiles=720p&Signature=REDACTED&signature=REDACTED#frag',
  );
  assert.equal(
    redactFn('/streams/v1/seg.m4s?X-Amz-Signature=sigval&X-Amz-Security-Token=stval&ok=1'),
    '/streams/v1/seg.m4s?X-Amz-Signature=REDACTED&X-Amz-Security-Token=REDACTED&ok=1',
  );
  assert.ok(
    studioAppJs.includes('HLS manifest ${redactTokenQuery(streamUrl)}'),
    'attachHls error log must redact streamUrl token query',
  );
  assert.ok(
    studioAppJs.includes('Attached native HLS stream: ${redactTokenQuery(streamUrl)}'),
    'attachHls native HLS log must redact streamUrl token query',
  );
});

test('Compute policy view fails closed on manage_manifests, preserves auth_idp, and refuses unloaded policy', async () => {
  const computeSrc = fs.readFileSync(new URL('./views/compute.js', import.meta.url), 'utf8');
  assert.ok(
    computeSrc.includes('manage_manifests === true'),
    'compute.js must fail closed on manage_manifests === true',
  );
  assert.equal(
    computeSrc.includes("mode: 'disabled'"),
    false,
    'compute.js must never synthesize { mode: "disabled" } for auth_idp',
  );

  // buildComputeBatchPayload rejects null/undefined currentPolicy and preserves loaded auth_idp
  assert.throws(
    () => buildComputeBatchPayload({ profiles: ['720p'] }, null),
    /Runtime policy must be loaded/,
  );

  const preserved = buildComputeBatchPayload(
    { profiles: ['720p'], encode_preset: 'veryfast' },
    { auth: { mode: 'oidc', jwks_uri: 'https://idp.example.com/jwks.json' } },
  );
  const rtPreserved = preserved.find((d) => d.kind === 'RuntimePolicy');
  assert.deepEqual(rtPreserved.spec.auth_idp, {
    mode: 'oidc',
    jwks_uri: 'https://idp.example.com/jwks.json',
  });

  // renderComputePolicy hides apply button when manage_manifests is missing/false
  const origDoc = globalThis.document;
  let applyHidden = null;
  globalThis.document = {
    getElementById: (id) =>
      id === 'pol-apply-btn'
        ? { classList: { toggle: (_cls, hidden) => { applyHidden = hidden; } } }
        : null,
    querySelectorAll: () => [{ value: '720p' }],
  };
  try {
    renderComputePolicy(null, { permissions: {} });
    assert.equal(applyHidden, true);

    renderComputePolicy(null, { permissions: { manage_manifests: true } });
    assert.equal(applyHidden, false);

    // submitComputePolicy refuses submit when runtimePolicy is unloaded
    const notices = [];
    let batchCalled = false;
    await submitComputePolicy(
      {
        state: { runtimePolicy: null },
        notify: (type, msg) => notices.push({ type, msg }),
        api: { batchManifests: async () => { batchCalled = true; return {}; } },
      },
      false,
    );
    assert.equal(batchCalled, false);
    assert.equal(notices.length, 1);
    assert.equal(notices[0].type, 'error');
    assert.match(notices[0].msg, /not loaded/i);
  } finally {
    globalThis.document = origDoc;
  }
});

test('AdminApiClient invokes onUnauthorized hook on HTTP 401 and main.js wires it to signOut', async () => {
  const origFetch = globalThis.fetch;
  const origWin = globalThis.window;
  globalThis.window = globalThis.window || { location: { origin: 'http://127.0.0.1:9090' } };

  const unauthorizedCalls = [];
  globalThis.fetch = async () => ({
    ok: false,
    status: 401,
    statusText: 'Unauthorized',
    text: async () => JSON.stringify({ error: 'token expired' }),
  });

  try {
    const client = new AdminApiClient(
      () => ({ apiBase: 'http://127.0.0.1:9090', token: 'expired-tok' }),
      { onUnauthorized: (err) => unauthorizedCalls.push(err) },
    );

    await assert.rejects(
      () => client.listJobs(),
      (err) => err instanceof Error && err.status === 401 && err.message === 'token expired',
    );
    assert.equal(unauthorizedCalls.length, 1);
    assert.equal(unauthorizedCalls[0].status, 401);
  } finally {
    globalThis.fetch = origFetch;
    globalThis.window = origWin;
  }

  const mainSrc = fs.readFileSync(new URL('./main.js', import.meta.url), 'utf8');
  assert.ok(mainSrc.includes('onUnauthorized:'), 'main.js must wire onUnauthorized on AdminApiClient');
  assert.ok(mainSrc.includes('handleSessionUnauthorized('), 'main.js onUnauthorized must invoke handleSessionUnauthorized -> signOut');
});

test('P2-19/P2-20/P2-21/P2-22 fail-closed permissions, redaction, async race guards, and signOut cleanup hold', () => {
  const storageJs = fs.readFileSync(new URL('./views/storage.js', import.meta.url), 'utf8');
  const accessJs = fs.readFileSync(new URL('./views/access.js', import.meta.url), 'utf8');
  const manifestsJs = fs.readFileSync(new URL('./views/manifests.js', import.meta.url), 'utf8');
  assert.ok(storageJs.includes('manage_storage === true') && !storageJs.includes('manage_storage !== false'));
  assert.ok(accessJs.includes('manage_security === true') && !accessJs.includes('manage_security !== false'));
  assert.ok(manifestsJs.includes('manage_manifests === true') && !manifestsJs.includes('manage_manifests !== false'));

  const drawerJs = fs.readFileSync(new URL('./components/drawer.js', import.meta.url), 'utf8');
  const mainJs = fs.readFileSync(new URL('./main.js', import.meta.url), 'utf8');
  const appJs = fs.readFileSync(new URL('../../app.js', import.meta.url), 'utf8');
  const diagnosticsJs = fs.readFileSync(new URL('../../studio-diagnostics.js', import.meta.url), 'utf8');
  assert.ok(drawerJs.includes('activeDrawerReqId'), 'drawer must guard async timeline fetches');
  assert.ok(mainJs.includes('state.refreshSeq'), 'main.js polling must guard out-of-order responses');
  assert.ok(appJs.includes('activeSelectionSeq') && appJs.includes('activeAttachSeq'), 'Studio must guard video switching/player attachment races');
  assert.ok(diagnosticsJs.includes('redactTokenQuery(state.customStreamUrl)'));
  assert.ok(appJs.includes('redactTokenQuery(resolvedUrl)'));
  assert.ok(mainJs.includes('closeTimelineDrawer()') && mainJs.includes("el('reveal-key-modal')?.classList.add('hidden')"));

  // SEC-02: signIn passes allowPendingAuth so refreshCoreTelemetry throws 403/500 overview errors instead of exiting early
  const refreshMatch = mainJs.match(/async function refreshCoreTelemetry\([\s\S]*?\n\}/);
  assert.ok(refreshMatch, 'refreshCoreTelemetry definition missing');
  const overviewErrIdx = refreshMatch[0].indexOf("overview.status !== 'fulfilled'");
  const pendingAuthIdx = refreshMatch[0].indexOf('!allowPendingAuth && !state.authenticated');
  assert.ok(overviewErrIdx !== -1 && pendingAuthIdx !== -1 && overviewErrIdx < pendingAuthIdx,
    'refreshCoreTelemetry must throw overview.reason before !state.authenticated check');
  assert.ok(mainJs.includes('allowPendingAuth: true'), 'signIn must pass allowPendingAuth: true');
});

test('SEC-13 memory-only admin tokens, origin allowlist, and Studio playback cookie migration', () => {
  const origWin = globalThis.window;
  const origDoc = globalThis.document;
  const origStorage = globalThis.sessionStorage;

  const store = new Map();
  globalThis.sessionStorage = {
    getItem: (k) => (store.has(k) ? store.get(k) : null),
    setItem: (k, v) => store.set(k, String(v)),
    removeItem: (k) => store.delete(k),
  };
  globalThis.window = {
    location: { origin: 'https://admin.stream.example.com' },
    STREAM_ALLOWED_API_ORIGINS: ['https://api.stream.example.com'],
  };
  globalThis.document = {
    querySelector: () => null,
  };

  try {
    assert.equal(
      normalizeBaseUrl('https://admin.stream.example.com///'),
      'https://admin.stream.example.com',
    );
    assert.equal(
      normalizeBaseUrl('https://api.stream.example.com/v1/..'),
      'https://api.stream.example.com',
    );
    assert.throws(
      () => normalizeBaseUrl('https://attacker.example.com'),
      /Untrusted cross-origin API Base URL/,
    );
    assert.throws(
      () => normalizeBaseUrl('http://api.stream.example.com'),
      /Untrusted cross-origin API Base URL/,
    );

    saveStoredSession(true, 'https://api.stream.example.com', 'super-secret-admin-jwt');
    const savedRaw = store.get('stream_admin_console_session_v2');
    assert.ok(typeof savedRaw === 'string' && !savedRaw.includes('super-secret-admin-jwt'));
    assert.deepEqual(loadStoredSession(), {
      apiBase: 'https://api.stream.example.com',
      token: '',
    });

    // Legacy stored sessions with a `token` key must be scrubbed on load.
    store.set(
      'stream_admin_console_session_v2',
      JSON.stringify({ apiBase: 'https://admin.stream.example.com', token: 'legacy-leaked-tok' }),
    );
    assert.deepEqual(loadStoredSession(), {
      apiBase: 'https://admin.stream.example.com',
      token: '',
    });
    const scrubbedRaw = store.get('stream_admin_console_session_v2');
    assert.ok(typeof scrubbedRaw === 'string' && !scrubbedRaw.includes('legacy-leaked-tok'));
    clearStoredSession();
  } finally {
    globalThis.window = origWin;
    globalThis.document = origDoc;
    globalThis.sessionStorage = origStorage;
  }

  const mainJs = fs.readFileSync(new URL('./main.js', import.meta.url), 'utf8');
  assert.ok(!mainJs.includes('signIn(saved.apiBase, saved.token'), 'bootstrap must not auto-sign-in from stored tokens');

  const studioAppJs = fs.readFileSync(new URL('../../app.js', import.meta.url), 'utf8');
  assert.ok(studioAppJs.includes('function isTrustedApiOrigin('), 'Studio must validate apiBase against same-origin/allowlist');
  assert.ok(studioAppJs.includes('/playback-session'), 'Studio must mint HttpOnly playback cookie via POST /v1/videos/{id}/playback-session');
  assert.ok(studioAppJs.includes('playbackCookieVideos'), 'Studio must track active playback cookie videos');
  assert.ok(studioAppJs.includes('xhr.withCredentials = true'), 'Studio hls.js xhrSetup must enable credentials for playback cookies');
  assert.ok(studioAppJs.includes('request.allowCrossSiteCredentials = true'), 'Studio Shaka filter must enable credentials for playback cookies');
});
