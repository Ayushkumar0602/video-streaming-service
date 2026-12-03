/**
 * Pure SVG charts & telemetry formatting utilities for the Stream Studio Admin Control Plane.
 * Zero external dependencies so Content-Security-Policy `default-src 'self'` remains strict.
 */

export function escapeSvgText(value) {
  return String(value ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
}

export function fmtBytes(bytes) {
  const n = Number(bytes || 0);
  if (!Number.isFinite(n) || n <= 0) return '0 B';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  const idx = Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1024)));
  const scaled = n / (1024 ** idx);
  return `${scaled >= 100 || idx === 0 ? Math.round(scaled) : scaled.toFixed(1)} ${units[idx]}`;
}

export function fmtDurationMs(ms) {
  const n = Number(ms);
  if (!Number.isFinite(n) || n < 0) return '—';
  if (n < 1000) return `${Math.round(n)} ms`;
  const secs = n / 1000;
  if (secs < 60) return `${secs.toFixed(1)}s`;
  const mins = Math.floor(secs / 60);
  const rem = Math.round(secs % 60);
  return `${mins}m ${rem}s`;
}

export function fmtRelTime(iso, nowMs = Date.now()) {
  if (!iso) return '—';
  const ms = Date.parse(iso);
  if (!Number.isFinite(ms)) return '—';
  const diffSec = Math.round((nowMs - ms) / 1000);
  if (Math.abs(diffSec) < 5) return 'just now';
  if (diffSec < 0) {
    const abs = Math.abs(diffSec);
    if (abs < 60) return `in ${abs}s`;
    if (abs < 3600) return `in ${Math.round(abs / 60)}m`;
    return `in ${Math.round(abs / 3600)}h`;
  }
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.round(diffSec / 60)}m ago`;
  if (diffSec < 86400) return `${Math.round(diffSec / 3600)}h ago`;
  return `${Math.round(diffSec / 86400)}d ago`;
}

export function safeParseJson(raw, fallback = {}) {
  if (!raw || typeof raw !== 'string') return fallback;
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === 'object' ? parsed : fallback;
  } catch {
    return fallback;
  }
}

export function computePipelineHealthMetrics(overview = {}) {
  const q = overview.queue || {};
  const u = overview.uploads || {};
  const v = overview.videos || {};
  return {
    uploading: Number(u.active_sessions || 0),
    queued: Number(q.queued || 0),
    running: Number(q.running || 0),
    zombies: Number(overview.zombie_leases || 0),
    ready: Number(v.ready || 0),
    failed: Number(v.failed || 0),
  };
}

/**
 * Renders a crisp horizontal funnel distribution SVG showing current system flow.
 */
export function renderPipelineFunnelSvg(overview) {
  const m = computePipelineHealthMetrics(overview);
  const stages = [
    { label: 'Uploading', count: m.uploading, color: '#38bdf8' },
    { label: 'Queued', count: m.queued, color: '#818cf8' },
    { label: 'Processing', count: Math.max(0, m.running - m.zombies), color: '#a78bfa' },
    { label: 'Zombie Lease', count: m.zombies, color: '#f59e0b' },
    { label: 'Ready', count: m.ready, color: '#22c55e' },
    { label: 'Failed', count: m.failed, color: '#ef4444' },
  ];
  const maxVal = Math.max(1, ...stages.map((s) => s.count));
  const rowH = 26;
  const height = stages.length * rowH + 10;

  const rows = stages
    .map((s, idx) => {
      const y = idx * rowH + 6;
      const pct = Math.max(s.count > 0 ? 4 : 0, Math.round((s.count / maxVal) * 260));
      return `
        <g transform="translate(0, ${y})">
          <text x="0" y="14" fill="#94a3b8" font-size="11" font-family="ui-sans-serif, system-ui">${escapeSvgText(s.label)}</text>
          <rect x="92" y="3" width="260" height="14" rx="4" fill="#0f172a" stroke="#1e293b" />
          ${pct > 0 ? `<rect x="92" y="3" width="${pct}" height="14" rx="4" fill="${s.color}" opacity="0.9" />` : ''}
          <text x="362" y="14" fill="#e2e8f0" font-size="11" font-weight="600" font-family="ui-monospace, monospace">${s.count}</text>
        </g>`;
    })
    .join('');

  return `<svg viewBox="0 0 410 ${height}" width="100%" height="${height}" role="img" aria-label="Pipeline distribution chart">${rows}</svg>`;
}

const STAGE_ORDER = [
  { key: 'download', label: 'Download', color: '#38bdf8' },
  { key: 'probe', label: 'Probe', color: '#818cf8' },
  { key: 'transcode', label: 'Transcode', color: '#a855f7' },
  { key: 'package', label: 'Package', color: '#14b8a6' },
  { key: 'upload', label: 'Upload', color: '#22c55e' },
];

/**
 * Renders a proportional stacked SVG timing bar + legend for per-stage durations.
 */
export function renderStageTimingBarSvg(stageTimings = {}) {
  const entries = STAGE_ORDER
    .map((s) => ({ ...s, ms: Number(stageTimings[s.key] || 0) }))
    .filter((s) => Number.isFinite(s.ms) && s.ms > 0);
  const totalMs = entries.reduce((acc, s) => acc + s.ms, 0);
  if (totalMs <= 0) {
    return `<div class="muted" style="font-size:12px;">No per-stage timing samples recorded yet.</div>`;
  }

  let cursor = 0;
  const barWidth = 420;
  const rects = entries
    .map((e) => {
      const w = Math.max(4, Math.round((e.ms / totalMs) * barWidth));
      const x = cursor;
      cursor += w;
      const clampedWidth = Math.max(0, Math.min(w, barWidth - x));
      return `<rect x="${x}" y="0" width="${clampedWidth}" height="14" fill="${e.color}">
        <title>${escapeSvgText(e.label)}: ${escapeSvgText(fmtDurationMs(e.ms))}</title>
      </rect>`;
    })
    .join('');

  const legend = entries
    .map(
      (e) =>
        `<span class="timing-pill"><span class="timing-dot" style="background:${e.color}"></span><span>${escapeSvgText(e.label)}</span> <strong class="mono">${escapeSvgText(fmtDurationMs(e.ms))}</strong></span>`,
    )
    .join('');

  return `
    <div class="stage-timing-wrap">
      <svg viewBox="0 0 ${barWidth} 14" width="100%" height="14" class="timing-bar-svg" role="img" aria-label="Stage duration breakdown">
        <rect x="0" y="0" width="${barWidth}" height="14" rx="4" fill="#0f172a" />
        <g clip-path="inset(0 round 4px)">${rects}</g>
      </svg>
      <div class="timing-legend">${legend} <span class="timing-total mono">Total ${escapeSvgText(fmtDurationMs(totalMs))}</span></div>
    </div>
  `;
}

/**
 * Renders a staging disk occupancy bar SVG for worker nodes.
 */
export function renderStorageGaugeSvg(freeBytes, totalBytes) {
  const free = Math.max(0, Number(freeBytes || 0));
  const total = Math.max(0, Number(totalBytes || 0));
  if (total <= 0) {
    return `<div class="muted mono" style="font-size:11px;">Free: ${escapeSvgText(fmtBytes(free))} (capacity unknown)</div>`;
  }
  const used = Math.max(0, total - free);
  const usedPct = Math.min(100, Math.round((used / total) * 100));
  const color = usedPct >= 90 ? '#ef4444' : usedPct >= 75 ? '#f59e0b' : '#22c55e';
  const fillW = Math.round((usedPct / 100) * 200);
  return `
    <div class="disk-gauge">
      <svg viewBox="0 0 200 10" width="100%" height="10" role="img" aria-label="Staging disk usage">
        <rect x="0" y="0" width="200" height="10" rx="5" fill="#0f172a" stroke="#1e293b" />
        <rect x="0" y="0" width="${fillW}" height="10" rx="5" fill="${color}" />
      </svg>
      <div class="disk-gauge-meta mono">
        <span>${usedPct}% used</span>
        <span>${escapeSvgText(fmtBytes(free))} free / ${escapeSvgText(fmtBytes(total))}</span>
      </div>
    </div>
  `;
}
