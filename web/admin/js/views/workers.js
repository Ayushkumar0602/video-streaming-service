import { el, escapeHtml, fmtDate } from '../api.js';
import { fmtBytes, fmtRelTime, renderStorageGaugeSvg } from '../components/charts.mjs';

const GPU_TOKEN_RE = /(nvenc|videotoolbox|vaapi|qsv|cuda|amf|v4l2m2m|gpu)/i;

export function describeWorkerAccel(worker = {}) {
  const hwaccel = String(worker.hwaccel || worker.accel || '').trim();
  const encoder = String(worker.encoder || '').trim();
  const combined = `${hwaccel} ${encoder}`.trim();
  const isCpuExplicit = /^(cpu|none|software|libx264)$/i.test(hwaccel) && !GPU_TOKEN_RE.test(encoder);
  const isGpu = Boolean(combined && !isCpuExplicit && GPU_TOKEN_RE.test(combined));
  const supportsHwScale = worker.supports_hw_scale === true;

  const detailParts = [];
  if (hwaccel) detailParts.push(hwaccel);
  if (encoder && encoder.toLowerCase() !== hwaccel.toLowerCase()) detailParts.push(encoder);
  const detail = detailParts.join(' / ') || (isGpu ? 'gpu' : 'cpu');

  const label = isGpu
    ? `GPU · ${detail}${supportsHwScale ? ' (+hw-scale)' : ''}`
    : `CPU · ${detail}${hwaccel.toLowerCase() === 'cpu' || encoder.toLowerCase() === 'libx264' ? ' (fallback)' : ''}`;

  return {
    isGpu,
    supportsHwScale,
    badgeClass: isGpu ? 'badge-ok' : 'badge-neutral',
    label,
    hwScaleLabel: supportsHwScale ? 'hw-scale' : null,
  };
}

export function describeWorkerSlots(worker = {}) {
  const serverMode = String(worker.server_mode || worker.worker_mode || '').trim().toLowerCase();
  const executorKind = String(worker.executor_kind || '').trim().toLowerCase();
  const workerId = String(worker.worker_id || '').trim().toLowerCase();
  const isEphemeral =
    serverMode === 'worker-once' ||
    executorKind === 'worker-once' ||
    workerId.startsWith('worker-once-');

  if (isEphemeral) {
    const active =
      worker.active_jobs === undefined || worker.active_jobs === null
        ? 1
        : Math.min(1, Math.max(0, Number(worker.active_jobs) || 0));
    const cap = 1;
    const slotPct = Math.min(100, Math.round((active / cap) * 100));
    return {
      isEphemeral: true,
      active,
      cap,
      slotPct,
      text: `${active}/${cap}`,
      modeTag: 'ephemeral (1/1)',
    };
  }

  const cap = Math.max(1, Number(worker.max_concurrent_jobs || 1));
  const active = Math.max(0, Number(worker.active_jobs || 0));
  const slotPct = Math.min(100, Math.round((active / cap) * 100));
  return {
    isEphemeral: false,
    active,
    cap,
    slotPct,
    text: `${active}/${cap}`,
    modeTag: 'pool',
  };
}

export function renderWorkerCardHtml(w = {}) {
  const accelInfo = describeWorkerAccel(w);
  const slots = describeWorkerSlots(w);
  const totalBytes = Math.max(0, Number(w.total_staging_bytes ?? w.staging_total_bytes ?? 0));
  const freeBytes = Math.max(
    0,
    Number(
      w.free_staging_bytes ??
        w.staging_free_bytes ??
        (w.staging_used_bytes != null && totalBytes > 0
          ? Math.max(0, totalBytes - Number(w.staging_used_bytes))
          : 0)
    )
  );
  const usedBytes =
    w.staging_used_bytes != null
      ? Math.max(0, Number(w.staging_used_bytes))
      : Math.max(0, totalBytes - freeBytes);
  const underPressure = Boolean(w.staging_under_pressure);

  return `
    <article class="panel worker-card ${w.is_stale ? 'worker-stale' : ''}">
      <div class="panel-head">
        <div>
          <div class="mono" style="font-weight:700;">${escapeHtml(w.worker_id)}</div>
          <div class="muted mono" style="font-size:11px;">${escapeHtml(w.hostname)} · ${escapeHtml(w.server_mode || w.worker_mode || '—')} · ${escapeHtml(w.executor_kind || '—')}</div>
        </div>
        <span class="badge ${w.is_stale ? 'badge-warn' : 'badge-ok'} mono">${w.is_stale ? 'STALE' : 'ONLINE'}</span>
      </div>
      <div style="display:flex; gap:6px; flex-wrap:wrap; margin-bottom:10px;">
        <span class="badge ${accelInfo.badgeClass} mono">${escapeHtml(accelInfo.label)}</span>
        <span class="badge ${slots.isEphemeral ? 'badge-info' : 'badge-neutral'} mono">slots: ${escapeHtml(slots.text)}${slots.isEphemeral ? ' · ephemeral' : ''}</span>
        <span class="badge badge-neutral mono">hb: ${escapeHtml(fmtRelTime(w.last_heartbeat_at))}</span>
        ${underPressure ? '<span class="badge badge-err mono">STAGING PRESSURE</span>' : ''}
      </div>
      <div class="progress-inline" style="margin-bottom:12px;">
        <div class="progress-track"><div class="progress-fill" style="width:${slots.slotPct}%"></div></div>
        <span class="mono muted">${slots.slotPct}% busy</span>
      </div>
      <div class="muted" style="font-size:11px; margin-bottom:4px;">
        Staging Volume ${totalBytes > 0 ? `(${escapeHtml(fmtBytes(usedBytes))} used)` : ''}
      </div>
      ${renderStorageGaugeSvg(freeBytes, totalBytes)}
      <div class="muted mono" style="font-size:11px; margin-top:8px;">Started ${escapeHtml(fmtDate(w.started_at))}</div>
    </article>`;
}

export function renderWorkersMarkup(workers = []) {
  if (!workers.length) {
    return `
      <div class="panel" style="grid-column: 1 / -1;">
        <div class="muted">No active worker heartbeats registered yet. In serverless mode (<code>api</code> + <code>worker-http</code>/<code>worker-once</code>), ephemeral workers appear here while running jobs; long-running <code>--mode worker</code> or <code>--mode all</code> nodes report continuously every 20s.</div>
      </div>`;
  }
  return workers.map((w) => renderWorkerCardHtml(w)).join('');
}

export function bindWorkersView(ctx) {
  el('workers-refresh-btn')?.addEventListener('click', () => refreshWorkers(ctx));
}

export async function refreshWorkers(ctx) {
  const grid = el('workers-grid');
  if (!grid) return;

  try {
    const workers = await ctx.api.listWorkers(100);
    ctx.state.workers = workers || [];
    renderWorkersGrid(ctx.state.workers);
  } catch (err) {
    grid.innerHTML = `<div class="panel"><div class="text-danger mono">${escapeHtml(err.message)}</div></div>`;
  }
}

export function renderWorkersGrid(workers) {
  const grid = el('workers-grid');
  if (!grid) return;

  const onlineCount = workers.filter((w) => !w.is_stale).length;
  const staleCount = workers.filter((w) => w.is_stale).length;
  if (el('workers-stat-online')) el('workers-stat-online').textContent = String(onlineCount);
  if (el('workers-stat-stale')) el('workers-stat-stale').textContent = String(staleCount);

  grid.innerHTML = renderWorkersMarkup(workers);
}
