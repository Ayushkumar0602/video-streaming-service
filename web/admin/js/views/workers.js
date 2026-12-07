import { el, escapeHtml, fmtDate } from '../api.js';
import { fmtRelTime, renderStorageGaugeSvg } from '../components/charts.mjs';

export function bindWorkersView(ctx) {
  el('workers-refresh-btn')?.addEventListener('click', () => refreshWorkers(ctx));
}

export async function refreshWorkers(ctx) {
  const grid = el('workers-grid');
  if (!grid) return;

  try {
    const workers = await ctx.api.listWorkers(100);
    renderWorkersGrid(workers || []);
  } catch (err) {
    grid.innerHTML = `<div class="panel"><div class="text-danger mono">${escapeHtml(err.message)}</div></div>`;
  }
}

function renderWorkersGrid(workers) {
  const grid = el('workers-grid');
  if (!grid) return;

  const onlineCount = workers.filter((w) => !w.is_stale).length;
  const staleCount = workers.filter((w) => w.is_stale).length;
  if (el('workers-stat-online')) el('workers-stat-online').textContent = String(onlineCount);
  if (el('workers-stat-stale')) el('workers-stat-stale').textContent = String(staleCount);

  if (!workers.length) {
    grid.innerHTML = `
      <div class="panel" style="grid-column: 1 / -1;">
        <div class="muted">No active worker heartbeats registered yet. In serverless mode (<code>api</code> + <code>worker-http</code>/<code>worker-once</code>), ephemeral workers appear here while running jobs; long-running <code>--mode worker</code> or <code>--mode all</code> nodes report continuously every 20s.</div>
      </div>`;
    return;
  }

  grid.innerHTML = workers
    .map((w) => {
      const cap = Math.max(1, Number(w.max_concurrent_jobs || 1));
      const active = Math.max(0, Number(w.active_jobs || 0));
      const slotPct = Math.min(100, Math.round((active / cap) * 100));
      return `
        <article class="panel worker-card ${w.is_stale ? 'worker-stale' : ''}">
          <div class="panel-head">
            <div>
              <div class="mono" style="font-weight:700;">${escapeHtml(w.worker_id)}</div>
              <div class="muted mono" style="font-size:11px;">${escapeHtml(w.hostname)} · ${escapeHtml(w.server_mode)} · ${escapeHtml(w.executor_kind)}</div>
            </div>
            <span class="badge ${w.is_stale ? 'badge-warn' : 'badge-ok'} mono">${w.is_stale ? 'STALE' : 'ONLINE'}</span>
          </div>
          <div style="display:flex; gap:6px; flex-wrap:wrap; margin-bottom:10px;">
            <span class="badge badge-info mono">accel: ${escapeHtml(w.accel)}</span>
            <span class="badge badge-neutral mono">slots: ${active}/${cap}</span>
            <span class="badge badge-neutral mono">hb: ${escapeHtml(fmtRelTime(w.last_heartbeat_at))}</span>
          </div>
          <div class="progress-inline" style="margin-bottom:12px;">
            <div class="progress-track"><div class="progress-fill" style="width:${slotPct}%"></div></div>
            <span class="mono muted">${slotPct}% busy</span>
          </div>
          <div class="muted" style="font-size:11px; margin-bottom:4px;">Staging Volume</div>
          ${renderStorageGaugeSvg(w.free_staging_bytes, w.total_staging_bytes)}
          <div class="muted mono" style="font-size:11px; margin-top:8px;">Started ${escapeHtml(fmtDate(w.started_at))}</div>
        </article>`;
    })
    .join('');
}
