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
