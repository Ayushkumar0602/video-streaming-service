import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath, pathToFileURL } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ROOT = path.resolve(__dirname, '..');

function readRepoFile(relPath) {
  return fs.readFileSync(path.join(ROOT, relPath), 'utf8');
}

function listJsFiles(dir) {
  const results = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...listJsFiles(full));
    } else if (entry.isFile() && (entry.name.endsWith('.js') || entry.name.endsWith('.mjs'))) {
      results.push(full);
    }
  }
  return results.sort();
}

function makeJwtWithPayload(payloadObj) {
  const header = Buffer.from(JSON.stringify({ alg: 'RS256', typ: 'JWT' })).toString('base64url');
  const payload = Buffer.from(JSON.stringify(payloadObj)).toString('base64url');
  return `${header}.${payload}.fakesig`;
}

// Provide minimal browser-safe globals before importing Admin ES modules in Node.
if (typeof globalThis.window === 'undefined') {
  globalThis.window = { location: { origin: 'http://127.0.0.1:9090' } };
}
if (typeof globalThis.document === 'undefined') {
  globalThis.document = {
    getElementById: () => null,
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
  };
}
if (typeof globalThis.sessionStorage === 'undefined') {
  const mem = new Map();
  globalThis.sessionStorage = {
    getItem: (k) => (mem.has(k) ? mem.get(k) : null),
    setItem: (k, v) => mem.set(k, String(v)),
    removeItem: (k) => mem.delete(k),
  };
}

test('all web/admin ES modules import cleanly and never persist secrets in localStorage', async () => {
  const adminJsDir = path.join(ROOT, 'web', 'admin', 'js');
  const files = listJsFiles(adminJsDir).filter((f) => !f.endsWith('.test.mjs'));
  assert.ok(files.length >= 10, 'expected all admin JS modules to be discovered');

  for (const file of files) {
    const src = fs.readFileSync(file, 'utf8');
    assert.equal(
      /\blocalStorage\b/.test(src),
      false,
      `${path.relative(ROOT, file)} must NOT reference localStorage (use sessionStorage only)`
    );
    await import(pathToFileURL(file).href);
  }

  const appJs = readRepoFile('web/app.js');
  assert.equal(
    /localStorage\.setItem\([^)]*(authToken|token|secret|apiKey|bearer)/i.test(appJs),
    false,
    'web/app.js must never store auth tokens or secrets in localStorage'
  );
});

test('AdminApiClient supports quota CRUD routes, payloads, and graceful HTTP error handling', async () => {
  const apiMod = await import(pathToFileURL(path.join(ROOT, 'web/admin/js/api.js')).href);
  const { AdminApiClient, parseJwtClaims, saveStoredSession, loadStoredSession, clearStoredSession } = apiMod;

  const calls = [];
  let nextResponse = { status: 200, ok: true, statusText: 'OK', text: '[]' };
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, opts) => {
    calls.push({ url, opts });
    const resp = nextResponse;
    return {
      ok: resp.ok,
      status: resp.status,
      statusText: resp.statusText,
      text: async () => resp.text,
    };
  };

  try {
    const client = new AdminApiClient(() => ({
      apiBase: 'http://127.0.0.1:9090/',
      token: 'sk_live_test_admin_key',
    }));

    await client.listQuotas();
    assert.equal(calls.at(-1).url, 'http://127.0.0.1:9090/v1/admin/quotas');
    assert.equal(calls.at(-1).opts.method, 'GET');
    assert.equal(calls.at(-1).opts.headers['X-Admin-Token'], 'sk_live_test_admin_key');

    nextResponse = {
      status: 200,
      ok: true,
      statusText: 'OK',
      text: JSON.stringify({ tenant_id: '*', usage: { used_storage_bytes: 0 } }),
    };
    const globalView = await client.getQuota('*');
    assert.equal(calls.at(-1).url, 'http://127.0.0.1:9090/v1/admin/quotas/*');
    assert.equal(globalView.tenant_id, '*');

    const quotaPayload = {
      max_storage_bytes: 10_737_418_240,
      max_concurrent_uploads: 5,
      max_active_jobs: 3,
      max_video_duration_secs: 3600,
      max_source_pixels: 8_294_400,
    };
    nextResponse = {
      status: 200,
      ok: true,
      statusText: 'OK',
      text: JSON.stringify({ tenant_id: 'acme-corp', ...quotaPayload }),
    };
    await client.upsertQuota('acme-corp', quotaPayload);
    assert.equal(calls.at(-1).url, 'http://127.0.0.1:9090/v1/admin/quotas/acme-corp');
    assert.equal(calls.at(-1).opts.method, 'PUT');
    assert.deepEqual(JSON.parse(calls.at(-1).opts.body), quotaPayload);

    nextResponse = { status: 204, ok: true, statusText: 'No Content', text: '' };
    const delRes = await client.deleteQuota('acme-corp');
    assert.equal(calls.at(-1).url, 'http://127.0.0.1:9090/v1/admin/quotas/acme-corp');
    assert.equal(calls.at(-1).opts.method, 'DELETE');
    assert.equal(delRes, null);

    // Graceful 403 / 404 / 429 / 503 error propagation
    for (const [status, msg] of [
      [403, 'forbidden'],
      [404, 'not found'],
      [429, 'quota exceeded'],
      [503, 'database unavailable'],
    ]) {
      nextResponse = {
        status,
        ok: false,
        statusText: 'ERR',
        text: JSON.stringify({ error: msg }),
      };
      await assert.rejects(
        () => client.listQuotas(),
        (err) => err instanceof Error && err.status === status && err.message === msg
      );
    }

    // sessionStorage-only non-secret apiBase persistence round-trip (tokens never persisted)
    saveStoredSession(true, 'http://127.0.0.1:9090', 'secret-tab-token');
    assert.deepEqual(loadStoredSession(), {
      apiBase: 'http://127.0.0.1:9090',
      token: '',
    });
    const rawStored = globalThis.sessionStorage.getItem('stream_admin_console_session_v2');
    assert.ok(typeof rawStored === 'string' && !rawStored.includes('secret-tab-token'));
    await assert.rejects(
      () => new AdminApiClient(() => ({ apiBase: 'https://evil.example.com', token: 'secret' })).getQuota('*'),
      /Untrusted cross-origin API Base URL/
    );
    clearStoredSession();
    assert.equal(loadStoredSession(), null);

    // Safe JWT claim decoding (never throws on opaque API key)
    assert.equal(parseJwtClaims('sk_live_opaque_key'), null);
    const jwt = makeJwtWithPayload({ sub: 'alice', tenant_id: 'acme', exp: 1900000000 });
    assert.equal(parseJwtClaims(jwt)?.sub, 'alice');
  } finally {
    globalThis.fetch = origFetch;
  }
});

test('Compute policy builder supports max_fps, distributed_chunking, cookie_enabled, direct_segment_uris, and slow presets', async () => {
  const computeMod = await import(pathToFileURL(path.join(ROOT, 'web/admin/js/views/compute.js')).href);
  const { buildComputeBatchPayload, extractComputePolicyViewModel } = computeMod;

  const vm = extractComputePolicyViewModel({
    version: 7,
    media: {
      profiles: ['360p', '720p', '1080p'],
      encode_preset: 'slower',
      max_fps: 30,
      distributed_chunking: true,
      distributed_split_min_secs: 450,
    },
    abr_player: {
      direct_segment_uris: false,
      cookie_enabled: false,
    },
  });
  assert.equal(vm.maxFps, '30');
  assert.equal(vm.distributedChunking, true);
  assert.equal(vm.distributedSplitMinSecs, '450');
  assert.equal(vm.directSegmentUris, false);
  assert.equal(vm.cookieEnabled, false);
  assert.equal(vm.encodePreset, 'slower');

  const payload = buildComputeBatchPayload(
    {
      topology: 'ecs',
      worker_executor: 'ecs_task',
      accel: 'nvenc',
      max_concurrent_jobs: 4,
      min_free_staging_gb: 2,
      profiles: ['360p', '720p', '1080p'],
      encode_preset: 'veryslow',
      max_fps: '60',
      distributed_chunking: true,
      distributed_split_min_secs: 600,
      direct_segment_uris: false,
      cookie_enabled: true,
    },
    { auth: { mode: 'oidc' } }
  );

  assert.equal(payload.length, 2);
  const runtimeDoc = payload.find((d) => d.kind === 'RuntimePolicy');
  assert.ok(runtimeDoc);
  assert.equal(runtimeDoc.api_version, 'streamstudio.io/v1alpha2');
  assert.equal(runtimeDoc.spec.media_defaults.encode_preset, 'veryslow');
  assert.equal(runtimeDoc.spec.media_defaults.max_fps, 60);
  assert.equal(runtimeDoc.spec.media_defaults.distributed_chunking, true);
  assert.equal(runtimeDoc.spec.media_defaults.distributed_split_min_secs, 600);
  assert.equal(runtimeDoc.spec.abr_player.direct_segment_uris, false);
  assert.equal(runtimeDoc.spec.abr_player.cookie_enabled, true);
  assert.equal(runtimeDoc.spec.playback_plane.cookie_enabled, true);
  assert.equal(runtimeDoc.spec.playback_plane.suppress_unsigned_direct_urls, true);

  // Blank max_fps clears to null cleanly
  const clearedPayload = buildComputeBatchPayload(
    { profiles: ['720p'], encode_preset: 'slow', max_fps: '' },
    {}
  );
  const clearedRuntime = clearedPayload.find((d) => d.kind === 'RuntimePolicy');
  assert.equal(clearedRuntime.spec.media_defaults.max_fps, null);
  assert.equal(clearedRuntime.spec.media_defaults.encode_preset, 'slow');

  const adminHtml = readRepoFile('web/admin/index.html');
  for (const preset of ['slow', 'slower', 'veryslow']) {
    assert.match(adminHtml, new RegExp(`value="${preset}"`), `missing encode preset ${preset} in HTML`);
  }
  for (const id of [
    'pol-max-fps',
    'pol-distributed-chunking',
    'pol-distributed-split-min-secs',
    'pol-cookie-enabled',
    'pol-direct-segments',
  ]) {
    assert.match(adminHtml, new RegExp(`id="${id}"`), `missing #${id} in web/admin/index.html`);
  }
});

test('Workers view renders GPU/CPU accel badges, 1/1 ephemeral vs n/m pool slots, and XSS-safe telemetry', async () => {
  const workersMod = await import(pathToFileURL(path.join(ROOT, 'web/admin/js/views/workers.js')).href);
  const { describeWorkerAccel, describeWorkerSlots, renderWorkersMarkup } = workersMod;

  const gpu = describeWorkerAccel({
    accel: 'nvenc',
    encoder: 'h264_nvenc',
    supports_hw_scale: true,
  });
  assert.equal(gpu.isGpu, true);
  assert.match(gpu.label, /GPU/i);
  assert.match(gpu.label, /nvenc/i);

  const cpu = describeWorkerAccel({ accel: 'cpu', encoder: 'libx264', supports_hw_scale: false });
  assert.equal(cpu.isGpu, false);
  assert.match(cpu.label, /CPU/i);

  const ephemeralSlots = describeWorkerSlots({
    worker_id: 'worker-once-123',
    server_mode: 'worker-once',
    executor_kind: 'worker-once',
    active_jobs: 1,
    max_concurrent_jobs: 4,
  });
  assert.equal(ephemeralSlots.isEphemeral, true);
  assert.equal(ephemeralSlots.active, 1);
  assert.equal(ephemeralSlots.cap, 1);
  assert.equal(ephemeralSlots.text, '1/1');

  const poolSlots = describeWorkerSlots({
    worker_id: 'worker-node-1',
    server_mode: 'worker',
    executor_kind: 'embedded',
    active_jobs: 2,
    max_concurrent_jobs: 4,
  });
  assert.equal(poolSlots.isEphemeral, false);
  assert.equal(poolSlots.text, '2/4');

  const html = renderWorkersMarkup([
    {
      worker_id: '<img src=x onerror=alert(1)>',
      hostname: 'gpu-host-01',
      server_mode: 'worker-once',
      executor_kind: 'worker-once',
      accel: 'nvenc',
      supports_hw_scale: true,
      active_jobs: 1,
      max_concurrent_jobs: 4,
      free_staging_bytes: 5 * 1024 ** 3,
      total_staging_bytes: 20 * 1024 ** 3,
      last_heartbeat_at: new Date().toISOString(),
      started_at: new Date().toISOString(),
      is_stale: false,
    },
  ]);
  assert.equal(html.includes('<img'), false, 'worker_id must be HTML escaped');
  assert.match(html, /&lt;img src=x onerror=alert\(1\)&gt;/);
  assert.match(html, /slots:\s*1\/1/);
  assert.match(html, /GPU/);
});

test('Overview view computes and renders worker-aggregated staging disk meter even in API split mode', async () => {
  const overviewMod = await import(pathToFileURL(path.join(ROOT, 'web/admin/js/views/overview.js')).href);
  const { computeAggregatedStagingTelemetry, renderStagingMeterHtml } = overviewMod;

  const agg = computeAggregatedStagingTelemetry(
    { server_mode: 'api', staging_pressure_active: true },
    [
      {
        worker_id: 'wk-1',
        is_stale: false,
        free_staging_bytes: 2 * 1024 ** 3,
        total_staging_bytes: 10 * 1024 ** 3,
      },
      {
        worker_id: 'wk-2',
        is_stale: false,
        staging_free_bytes: 3 * 1024 ** 3,
        staging_used_bytes: 7 * 1024 ** 3,
        total_staging_bytes: 10 * 1024 ** 3,
        staging_under_pressure: true,
      },
    ]
  );

  assert.equal(agg.workerCount, 2);
  assert.equal(agg.totalBytes, 20 * 1024 ** 3);
  assert.equal(agg.freeBytes, 5 * 1024 ** 3);
  assert.equal(agg.usedBytes, 15 * 1024 ** 3);
  assert.equal(agg.underPressure, true);

  const meterHtml = renderStagingMeterHtml({ server_mode: 'api', staging_pressure_active: true }, [
    {
      worker_id: 'wk-1',
      is_stale: false,
      free_staging_bytes: 2 * 1024 ** 3,
      total_staging_bytes: 10 * 1024 ** 3,
    },
  ]);
  assert.match(meterHtml, /PRESSURE/);
  assert.match(meterHtml, /80% used/);

  const adminHtml = readRepoFile('web/admin/index.html');
  assert.match(adminHtml, /id="ov-staging-meter"/);
});

test('Diagnostics view renders explicit Cluster-vs-Pod ALB Log Scope Banner', async () => {
  const diagMod = await import(pathToFileURL(path.join(ROOT, 'web/admin/js/views/diagnostics.js')).href);
  const { renderLogScopeBannerHtml } = diagMod;

  const bannerHtml = renderLogScopeBannerHtml({
    execution_logs: [{ id: '1' }, { id: '2' }],
    logs: [{ level: 'INFO' }, { level: 'INFO' }, { level: 'WARN' }],
  });
  assert.match(bannerHtml, /execution_logs/i);
  assert.match(bannerHtml, /ALB/i);
  assert.match(bannerHtml, /ring buffer|in-memory/i);
  assert.match(bannerHtml, /stream-control-plane|control-plane/i);
  assert.match(bannerHtml, /stream-playback|playback/i);

  const adminHtml = readRepoFile('web/admin/index.html');
  assert.match(adminHtml, /id="diag-log-scope-banner"/);
});

test('Access Control view supports per-tenant quotas CRUD rendering, validation, XSS escaping, and cookie/session status', async () => {
  const accessMod = await import(pathToFileURL(path.join(ROOT, 'web/admin/js/views/access.js')).href);
  const { buildQuotaUpsertPayload, renderQuotaRowsHtml, renderSessionAuthStatusHtml } = accessMod;

  const payload = buildQuotaUpsertPayload({
    tenant_id: ' * ',
    max_storage_bytes: '10737418240',
    max_concurrent_uploads: '4',
    max_active_jobs: '',
    max_video_duration_secs: '1800',
    max_source_pixels: '8294400',
  });
  assert.deepEqual(payload, {
    tenant_id: '*',
    body: {
      max_storage_bytes: 10737418240,
      max_concurrent_uploads: 4,
      max_active_jobs: null,
      max_video_duration_secs: 1800,
      max_source_pixels: 8294400,
    },
  });

  assert.throws(() => buildQuotaUpsertPayload({ tenant_id: 'bad tenant/id' }));
  assert.throws(() =>
    buildQuotaUpsertPayload({ tenant_id: 'acme', max_concurrent_uploads: '-1' })
  );

  const rowsHtml = renderQuotaRowsHtml(
    [
      {
        tenant_id: '*',
        policy: {
          tenant_id: '*',
          max_storage_bytes: 10 * 1024 ** 3,
          max_concurrent_uploads: 5,
          max_active_jobs: 2,
          max_video_duration_secs: 3600,
          max_source_pixels: 8294400,
        },
        effective_policy: {
          tenant_id: '*',
          max_storage_bytes: 10 * 1024 ** 3,
          max_concurrent_uploads: 5,
          max_active_jobs: 2,
          max_video_duration_secs: 3600,
          max_source_pixels: 8294400,
        },
        usage: { tenant_id: '*', used_storage_bytes: 2 * 1024 ** 3, active_uploads: 1, active_jobs: 1 },
      },
      {
        tenant_id: '<script>xss</script>',
        policy: null,
        effective_policy: null,
        usage: {
          tenant_id: '<script>xss</script>',
          used_storage_bytes: 0,
          active_uploads: 0,
          active_jobs: 0,
        },
      },
    ],
    true
  );
  assert.match(rowsHtml, /Global Default/);
  assert.equal(rowsHtml.includes('<script>'), false, 'tenant_id must be HTML escaped');
  assert.match(rowsHtml, /&lt;script&gt;xss&lt;\/script&gt;/);
  assert.match(rowsHtml, /data-delete-quota="\*"/);

  const sessionHtml = renderSessionAuthStatusHtml({
    token: makeJwtWithPayload({ sub: 'admin@acme.test', tenant_id: 'acme', exp: 1900000000 }),
    whoami: { mode: 'oidc', principal: 'admin@acme.test', allow_public_streams: false },
    runtimePolicy: { abr_player: { cookie_enabled: true, direct_segment_uris: false } },
  });
  assert.match(sessionHtml, /JWT/i);
  assert.match(sessionHtml, /stream_pb/i);
  assert.match(sessionHtml, /Enabled/i);

  const adminHtml = readRepoFile('web/admin/index.html');
  for (const id of [
    'acl-session-auth-status',
    'acl-quotas-panel',
    'acl-quota-form',
    'acl-quota-tenant-id',
    'acl-quotas-tbody',
  ]) {
    assert.match(adminHtml, new RegExp(`id="${id}"`), `missing #${id} in web/admin/index.html`);
  }
});

test('Studio JWT expiry helper safely handles opaque keys, <5m warnings, and expired tokens', () => {
  const require = createRequire(import.meta.url);
  const { parseJwtClaims, evaluateTokenExpiry, formatCountdownSeconds } = require('../web/jwt-session.js');

  assert.equal(parseJwtClaims(''), null);
  assert.equal(parseJwtClaims('sk_live_not_a_jwt'), null);
  assert.equal(parseJwtClaims('bad.jwt.payload'), null);

  assert.deepEqual(evaluateTokenExpiry('sk_live_not_a_jwt', 1_000_000), {
    isJwt: false,
    status: 'non_jwt',
    shouldWarn: false,
    remainingSecs: null,
    exp: null,
    claims: null,
  });

  const nowMs = 1_700_000_000_000;
  const nowSec = Math.floor(nowMs / 1000);

  const healthyJwt = makeJwtWithPayload({ sub: 'u1', exp: nowSec + 1800 });
  const healthyInfo = evaluateTokenExpiry(healthyJwt, nowMs, 300);
  assert.equal(healthyInfo.isJwt, true);
  assert.equal(healthyInfo.status, 'ok');
  assert.equal(healthyInfo.shouldWarn, false);
  assert.equal(healthyInfo.remainingSecs, 1800);

  const soonJwt = makeJwtWithPayload({ sub: 'u1', exp: nowSec + 185 });
  const soonInfo = evaluateTokenExpiry(soonJwt, nowMs, 300);
  assert.equal(soonInfo.isJwt, true);
  assert.equal(soonInfo.status, 'expiring_soon');
  assert.equal(soonInfo.shouldWarn, true);
  assert.equal(soonInfo.remainingSecs, 185);
  assert.equal(formatCountdownSeconds(185), '3m 05s');

  const expiredJwt = makeJwtWithPayload({ sub: 'u1', exp: nowSec - 10 });
  const expiredInfo = evaluateTokenExpiry(expiredJwt, nowMs, 300);
  assert.equal(expiredInfo.isJwt, true);
  assert.equal(expiredInfo.status, 'expired');
  assert.equal(expiredInfo.shouldWarn, true);
  assert.equal(expiredInfo.remainingSecs, 0);

  const studioHtml = readRepoFile('web/index.html');
  assert.match(studioHtml, /jwt-session\.js/);
  assert.match(studioHtml, /id="jwt-expiry-banner"/);
});
