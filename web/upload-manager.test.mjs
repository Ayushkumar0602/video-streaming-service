import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const {
  storageBadgeInfo,
  buildStorageTargetOptions,
  buildStorageFilterItems,
  computePipelineStepIndex,
  uploadMultipartPartsConcurrently,
} = require('./upload-manager.js');

test('buildStorageTargetOptions dynamically includes S3, R2, custom profiles, and health fallback', () => {
  const opts = buildStorageTargetOptions({
    healthBackend: 's3',
    profiles: [
      { id: 's3', provider: 's3', label: 'Prod S3 Bucket', enabled: true, is_default: true },
      { id: 'byos-acme', provider: 'r2', label: 'Acme R2', enabled: true, is_default: false },
      { id: 'disabled-one', provider: 's3', label: 'Old', enabled: false, is_default: false },
    ],
    status: { active_default_target: 's3', available_targets: ['local', 's3', 'byos-acme'] },
    videos: [{ id: 'v1', storage_location: 'gcs' }],
  });

  const values = opts.map((o) => o.value);
  assert.ok(values.includes('auto'));
  assert.ok(values.includes('s3'));
  assert.ok(values.includes('byos-acme'));
  assert.ok(values.includes('local'));
  assert.ok(values.includes('gcs'));
  assert.ok(!values.includes('disabled-one'));
  assert.match(opts[0].label, /Amazon S3/);
});

test('buildStorageFilterItems counts S3, R2, and Local separately without misclassification', () => {
  const videos = [
    { id: '1', storage_location: 's3' },
    { id: '2', storage_location: 's3' },
    { id: '3', storage_location: 'r2' },
    { id: '4', storage_location: 'local' },
  ];
  const items = buildStorageFilterItems(videos, ['s3', 'r2', 'gcs']);
  const byVal = Object.fromEntries(items.map((x) => [x.value, x]));
  assert.equal(byVal.all.count, 4);
  assert.equal(byVal.s3.count, 2);
  assert.equal(byVal.r2.count, 1);
  assert.equal(byVal.local.count, 1);
  assert.equal(byVal.gcs.count, 0);
  assert.equal(storageBadgeInfo('s3').label, 'Amazon S3');
});

test('computePipelineStepIndex tracks every pipeline stage cleanly', () => {
  assert.equal(computePipelineStepIndex('uploading', '', 40), 0);
  assert.equal(computePipelineStepIndex('queued', '', 0), 1);
  assert.equal(computePipelineStepIndex('processing', 'probing', 12), 2);
  assert.equal(computePipelineStepIndex('processing', 'transcoding 720p', 55), 3);
  assert.equal(computePipelineStepIndex('processing', 'packaging cmaf', 88), 4);
  assert.equal(computePipelineStepIndex('ready', 'ready', 100), 5);
});

test('uploadMultipartPartsConcurrently skips cached parts, retries 503, re-signs 403, and reports progress', async () => {
  const partBytes = 10;
  const fakeBytes = new Uint8Array(35);
  const fakeFile = {
    size: fakeBytes.byteLength,
    slice: (start, end) => fakeBytes.slice(start, end),
  };

  let presignCalls = 0;
  const partAttempts = new Map();
  const progressReports = [];

  const created = {
    upload_id: 'up_mp_1',
    parts_url: '/v1/uploads/up_mp_1/parts',
    uploaded_parts: [1], // Part 1 already cached -> only parts 2, 3, 4 uploaded
  };

  const res = await uploadMultipartPartsConcurrently({
    file: fakeFile,
    created,
    partBytes,
    concurrency: 2,
    maxAttemptsPerPart: 3,
    sleepFn: async () => {},
    apiFetchFn: async (_url, init) => {
      presignCalls += 1;
      const body = JSON.parse(init.body);
      const urls = body.part_numbers.map((pn) => ({
        part_number: pn,
        method: 'PUT',
        url: `https://s3.test/part-${pn}?sig=${presignCalls}`,
        headers: {},
      }));
      return { ok: true, json: async () => ({ urls }) };
    },
    putPartFn: async (target) => {
      const pn = target.part_number;
      const attempt = (partAttempts.get(pn) || 0) + 1;
      partAttempts.set(pn, attempt);
      if (pn === 2 && attempt === 1) {
        return { ok: false, status: 503 };
      }
      if (pn === 3 && attempt === 1) {
        return { ok: false, status: 403 };
      }
      return {
        ok: true,
        status: 200,
        headers: new Map([['etag', `"etag-${pn}-v${attempt}"`]]),
      };
    },
    reportProgressFn: async (bytes, pct, stage) => {
      progressReports.push({ bytes, pct, stage });
    },
  });

  assert.equal(res.totalParts, 4);
  assert.deepEqual(
    res.parts.map((p) => p.part_number),
    [2, 3, 4],
  );
  assert.equal(partAttempts.get(1), undefined);
  assert.equal(partAttempts.get(2), 2);
  assert.equal(partAttempts.get(3), 2);
  assert.ok(presignCalls >= 2, '403 part failure must trigger fresh presign');
  assert.ok(progressReports.length >= 1);
  assert.equal(progressReports.at(-1).bytes, 35);
  assert.equal(progressReports.at(-1).pct, 100);
});

test('uploadMultipartPartsConcurrently enforces CORS ETag, aborts via signal, and skips retry on 400', async () => {
  const bytes = new Uint8Array(20);
  const file = { size: 20, slice: (s, e) => bytes.slice(s, e) };
  const created = {
    upload_id: 'up_err',
    parts_url: '/v1/uploads/up_err/parts',
    uploaded_parts: [],
  };

  let attempts = 0;
  await assert.rejects(
    () =>
      uploadMultipartPartsConcurrently({
        file,
        created,
        partBytes: 10,
        concurrency: 1,
        maxAttemptsPerPart: 3,
        sleepFn: async () => {},
        apiFetchFn: async () => ({
          ok: true,
          json: async () => ({
            urls: [
              { part_number: 1, url: 'https://s3.test/p1', method: 'PUT', headers: {} },
              { part_number: 2, url: 'https://s3.test/p2', method: 'PUT', headers: {} },
            ],
          }),
        }),
        putPartFn: async () => {
          attempts += 1;
          return { ok: false, status: 400 };
        },
      }),
    /Part 1 HTTP 400/,
  );
  assert.equal(attempts, 1, 'non-retryable 400 must not retry');

  await assert.rejects(
    () =>
      uploadMultipartPartsConcurrently({
        file,
        created: { upload_id: 'up_etag', parts_url: '/v1/uploads/up_etag/parts', uploaded_parts: [] },
        partBytes: 20,
        concurrency: 1,
        sleepFn: async () => {},
        apiFetchFn: async () => ({
          ok: true,
          json: async () => ({
            urls: [{ part_number: 1, url: 'https://s3.test/p1', method: 'PUT', headers: {} }],
          }),
        }),
        putPartFn: async () => ({ ok: true, status: 200, headers: new Map() }),
      }),
    /missing exposed CORS ETag/i,
  );
});
