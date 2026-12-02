import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const {
  YouTubeAbrEstimator,
  createLatencyAwareLoaderClass,
  createAbrHlsConfig,
} = require('./abr-engine.js');

function makeMemoryStorage() {
  const map = new Map();
  return {
    getItem: (k) => (map.has(k) ? map.get(k) : null),
    setItem: (k, v) => map.set(k, String(v)),
  };
}

test('ignores 307 redirect TTFB and selects high rendition on fast link', () => {
  const storage = makeMemoryStorage();
  const est = new YouTubeAbrEstimator({
    defaultBandwidthBps: 5_000_000,
    storage,
  });

  // 2 MB chunk: 250ms waiting on 307 redirect + TLS (start=100 -> first=350),
  // followed by only 40ms wire transfer (end=390) => true throughput ~400 Mbps!
  const sample = est.recordSample({
    bytes: 2 * 1024 * 1024,
    loadingStartMs: 100,
    loadingFirstMs: 350,
    loadingEndMs: 390,
  });

  assert.equal(sample.ignored, false);
  assert.ok(sample.transferMs <= 41, `expected pure transfer ~40ms, got ${sample.transferMs}`);
  assert.ok(sample.sampleBps > 100_000_000, `expected >100Mbps, got ${sample.sampleBps}`);

  // Second fast sample triggers recoveryStreak -> fastEwma lock to 1080p!
  est.recordSample({
    bytes: 2 * 1024 * 1024,
    loadingStartMs: 500,
    loadingFirstMs: 700,
    loadingEndMs: 740,
  });

  const levels = [
    { bitrate: 800_000 },   // 360p
    { bitrate: 2_500_000 }, // 720p
    { bitrate: 5_500_000 }, // 1080p
  ];
  assert.equal(est.selectLevel(levels, 0, 18), 2);
});

test('ignores small <64KB init/audio chunks so handshake RTT does not cause low-quality lock-in', () => {
  const est = new YouTubeAbrEstimator({
    defaultBandwidthBps: 12_000_000,
    minPayloadSampleBytes: 65_536,
  });

  // 1 KB init segment taking 200ms -> naive calc would look like 40 kbps!
  const tiny = est.recordSample({
    bytes: 1024,
    loadingStartMs: 0,
    loadingFirstMs: 190,
    loadingEndMs: 200,
  });

  assert.equal(tiny.ignored, true);
  assert.equal(est.getEstimate(), 12_000_000);
});

test('LatencyAwareAbrLoader rewrites stats.loading and respects ResourceTiming', () => {
  class FakeBaseLoader {
    load(context, config, callbacks) {
      callbacks.onSuccess(
        { data: new Uint8Array(1024 * 1024) },
        { loaded: 1024 * 1024, loading: { start: 1000, first: 1400, end: 1450 } },
        context,
        null
      );
    }
  }

  const fakePerf = {
    getEntriesByName(url) {
      if (url === 'https://cdn.example.com/seg1.m4s') {
        return [{ responseStart: 200, responseEnd: 225, transferSize: 1024 * 1024 }];
      }
      return [];
    },
  };

  const est = new YouTubeAbrEstimator({ defaultBandwidthBps: 5_000_000 });
  const Loader = createLatencyAwareLoaderClass(FakeBaseLoader, est, fakePerf);
  const loader = new Loader();
  let observedStats = null;
  loader.load(
    { url: 'https://cdn.example.com/seg1.m4s' },
    {},
    {
      onSuccess(_resp, stats) {
        observedStats = stats;
      },
    }
  );

  assert.ok(observedStats);
  // 25ms ResourceTiming transfer duration stripped out the 400ms TTFB!
  const exposedDuration = observedStats.loading.end - observedStats.loading.start;
  assert.equal(exposedDuration, 25);
});

test('createAbrHlsConfig attaches fLoader and restores persisted session throughput', () => {
  const storage = makeMemoryStorage();
  const est1 = new YouTubeAbrEstimator({ defaultBandwidthBps: 5_000_000, storage });
  est1.recordSample({ bytes: 2 * 1024 * 1024, loadingStartMs: 0, loadingFirstMs: 0, loadingEndMs: 80 });

  const FakeHls = { DefaultConfig: { loader: class {} } };
  const cfg = createAbrHlsConfig({ max_buffer_secs: 25 }, FakeHls, storage);
  assert.equal(typeof cfg.fLoader, 'function');
  assert.equal(cfg.maxBufferLength, 25);
  assert.ok(cfg.abrEwmaDefaultEstimate > 10_000_000);
});
