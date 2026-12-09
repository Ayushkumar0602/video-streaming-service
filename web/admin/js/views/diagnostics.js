import { el, escapeHtml, fmtDate } from '../api.js';
import { fmtBytes } from '../components/charts.mjs';
import { openVideoTimelineDrawer } from '../components/drawer.js';

export function renderLogScopeBannerHtml(payload = {}) {
  const execLogs = Array.isArray(payload.execution_logs) ? payload.execution_logs : [];
  const rawLogs = Array.isArray(payload.logs) ? payload.logs : [];
  const execCount = execLogs.length;
  const podRingCount = Math.max(0, rawLogs.length - execCount);

  return `
    <div class="alert alert-info scope-banner" role="note">
      <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-bottom:6px;">
        <strong>Cluster vs. Pod Log Scope (ALB Multi-Replica Note)</strong>
        <div style="display:flex;gap:6px;flex-wrap:wrap;">
          <span class="badge badge-ok mono">Cluster DB execution_logs: ${execCount}</span>
          <span class="badge badge-warn mono">Pod-Local Ring Buffer: ${podRingCount}</span>
        </div>
      </div>
      <div style="font-size:12px;line-height:1.5;">
        <div><strong>Cluster-wide (PostgreSQL / DB <code>execution_logs</code> &amp; Audit):</strong> Pipeline stage transitions, transcode errors, worker lease events, and admin mutations across all <code>stream-control-plane</code> and worker pods.</div>
        <div><strong>Single-pod in-memory HTTP trace ring buffer (ALB-routed):</strong> Unfiltered HTTP trace lines in <code>logs</code> originate only from the single <code>stream-control-plane</code> pod that handled this request — <em>not</em> sibling <code>stream-control-plane</code> or <code>stream-playback</code> replicas behind an ALB. Filter by <code>video_id</code> for deterministic cluster DB logs, or inspect your centralized log aggregator for cross-replica ALB HTTP traces.</div>
      </div>
    </div>
  `;
}

export function bindDiagnosticsView(ctx) {
  el('diag-refresh-btn')?.addEventListener('click', () => refreshDiagnostics(ctx));
  el('diag-log-level')?.addEventListener('change', () => refreshDiagnostics(ctx));
  el('diag-log-video')?.addEventListener('input', () => refreshDiagnostics(ctx));
  el('diag-del-status')?.addEventListener('change', () => refreshDiagnostics(ctx));
  el('diag-outbox-status')?.addEventListener('change', () => refreshDiagnostics(ctx));

  document.querySelectorAll('[data-diag-tab]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const target = btn.getAttribute('data-diag-tab');
      document.querySelectorAll('[data-diag-tab]').forEach((b) =>
        b.classList.toggle('active', b === btn),
      );
      document.querySelectorAll('.diag-tab-panel').forEach((p) =>
        p.classList.toggle('hidden', p.id !== `diag-panel-${target}`),
      );
    });
  });

  el('diag-deletions-tbody')?.addEventListener('click', (ev) => {
    const btn = ev.target.closest('button[data-retry-del]');
    if (!btn) return;
    const id = btn.getAttribute('data-retry-del');
    ctx.confirm('Retry Deletion Job', `Re-queue deletion job ${id} immediately?`, async () => {
      try {
        await ctx.api.retryDeletion(id);
        ctx.notify('ok', `Deletion ${id} re-queued.`);
        await refreshDiagnostics(ctx);
      } catch (err) {
        ctx.notify('error', `Retry deletion failed: ${err.message}`);
      }
    });
  });

  el('diag-outbox-tbody')?.addEventListener('click', (ev) => {
    const btn = ev.target.closest('button[data-replay-outbox]');
    if (!btn) return;
    const id = btn.getAttribute('data-replay-outbox');
    ctx.confirm('Replay Webhook', `Reset webhook outbox entry ${id} to pending for immediate delivery?`, async () => {
      try {
        await ctx.api.replayOutbox(id);
        ctx.notify('ok', `Webhook ${id} queued for replay.`);
        await refreshDiagnostics(ctx);
      } catch (err) {
        ctx.notify('error', `Replay webhook failed: ${err.message}`);
      }
    });
  });

  el('diag-logs-list')?.addEventListener('click', (ev) => {
    const btn = ev.target.closest('button[data-timeline-vid]');
    if (!btn) return;
    openVideoTimelineDrawer(ctx, btn.getAttribute('data-timeline-vid'));
  });
}

export async function refreshDiagnostics(ctx) {
  const level = el('diag-log-level')?.value || '';
  const videoId = (el('diag-log-video')?.value || '').trim();
  const delStatus = el('diag-del-status')?.value || '';
  const outStatus = el('diag-outbox-status')?.value || '';

  const banner = el('diag-log-scope-banner');
  if (banner && !banner.innerHTML.trim()) {
    banner.innerHTML = renderLogScopeBannerHtml({});
  }

  const [logsRes, delRes, outRes] = await Promise.allSettled([
    ctx.api.getDiagnosticsLogs({ limit: 150, level, video_id: videoId }),
    ctx.api.listDeletions(delStatus, 100),
    ctx.api.listOutbox(outStatus, 100),
  ]);

  if (logsRes.status === 'fulfilled') {
    const payload = logsRes.value || {};
    if (banner) banner.innerHTML = renderLogScopeBannerHtml(payload);
    renderLogs(payload);
  } else {
    const list = el('diag-logs-list');
    if (list) {
      list.innerHTML = `<div class="alert alert-error mono">${escapeHtml(logsRes.reason?.message || 'Failed loading diagnostics logs')}</div>`;
    }
  }
  if (delRes.status === 'fulfilled') {
    renderDeletions(delRes.value || [], ctx.state.whoami);
  } else if (el('diag-deletions-tbody')) {
    el('diag-deletions-tbody').innerHTML = `<tr><td colspan="6" class="muted center-cell">${escapeHtml(delRes.reason?.message || 'Unavailable')}</td></tr>`;
  }
  if (outRes.status === 'fulfilled') {
    renderOutbox(outRes.value || [], ctx.state.whoami);
  } else if (el('diag-outbox-tbody')) {
    el('diag-outbox-tbody').innerHTML = `<tr><td colspan="6" class="muted center-cell">${escapeHtml(outRes.reason?.message || 'Unavailable')}</td></tr>`;
  }
}

function renderLogs(payload) {
  const container = el('diag-logs-list');
  if (!container) return;
  const execLogs = Array.isArray(payload.execution_logs) ? payload.execution_logs : [];
  const rawLogs = Array.isArray(payload.logs) ? payload.logs : [];

  if (execLogs.length) {
    container.innerHTML = execLogs
      .map(
        (l) => `
        <div class="exec-log-row level-${escapeHtml((l.level || 'info').toLowerCase())}">
          <div class="exec-log-meta mono">
            <span class="badge badge-${l.level === 'ERROR' ? 'err' : l.level === 'WARN' ? 'warn' : 'info'}">${escapeHtml(l.level)}</span>
            <span>${escapeHtml(l.component)}${l.stage ? ` / ${escapeHtml(l.stage)}` : ''}</span>
            ${l.worker_id ? `<span class="badge badge-neutral">${escapeHtml(l.worker_id)}</span>` : ''}
            ${l.video_id ? `<button type="button" class="btn btn-secondary btn-xs" data-timeline-vid="${escapeHtml(l.video_id)}">${escapeHtml(l.video_id)}</button>` : ''}
            <span class="muted">${escapeHtml(fmtDate(l.occurred_at))}</span>
          </div>
          <div class="exec-log-msg mono">${escapeHtml(l.message)}</div>
        </div>`,
      )
      .join('');
    return;
  }

  if (!rawLogs.length) {
    container.innerHTML = `<div class="muted" style="padding:16px;">No logs matching current filters.</div>`;
    return;
  }

  container.innerHTML = rawLogs
    .map(
      (l) => `
      <div class="exec-log-row level-${escapeHtml((l.level || 'info').toLowerCase())}">
        <div class="exec-log-meta mono">
          <span class="badge badge-${l.level === 'ERROR' ? 'err' : l.level === 'WARN' ? 'warn' : 'neutral'}">${escapeHtml(l.level)}</span>
          <span>${escapeHtml(l.target || 'server')}</span>
          <span class="muted">${escapeHtml(fmtDate(l.timestamp))}</span>
        </div>
        <div class="exec-log-msg mono">${escapeHtml(l.message)}</div>
      </div>`,
    )
    .join('');
}

function renderDeletions(items, whoami) {
  const tbody = el('diag-deletions-tbody');
  if (!tbody) return;
  const canOperate = whoami?.permissions?.operate_jobs !== false;
  if (!items.length) {
    tbody.innerHTML = `<tr><td colspan="6" class="muted center-cell">No deletion jobs recorded.</td></tr>`;
    return;
  }
  tbody.innerHTML = items
    .map(
      (d) => `
      <tr>
        <td class="mono">${escapeHtml(d.video_id)}<div class="muted" style="font-size:11px;">${escapeHtml(d.id)}</div></td>
        <td><span class="badge badge-${d.status === 'completed' ? 'ok' : d.status === 'dead_letter' ? 'err' : 'warn'} mono">${escapeHtml(d.status)}</span></td>
        <td class="mono">${escapeHtml(d.storage_location)} · ${d.attempts} try</td>
        <td class="mono">${escapeHtml(fmtBytes(d.reclaimed_bytes))}</td>
        <td class="mono wrap-cell">${d.last_error ? `<span class="text-danger">${escapeHtml(d.last_error)}</span>` : '<span class="muted">—</span>'}</td>
        <td class="right-cell">
          ${
            canOperate && (d.status === 'failed' || d.status === 'dead_letter')
              ? `<button type="button" class="btn btn-primary btn-xs" data-retry-del="${escapeHtml(d.id)}">Retry</button>`
              : '<span class="muted">—</span>'
          }
        </td>
      </tr>`,
    )
    .join('');
}

function renderOutbox(items, whoami) {
  const tbody = el('diag-outbox-tbody');
  if (!tbody) return;
  const canOperate = whoami?.permissions?.operate_jobs !== false;
  if (!items.length) {
    tbody.innerHTML = `<tr><td colspan="6" class="muted center-cell">No webhook outbox entries recorded.</td></tr>`;
    return;
  }
  tbody.innerHTML = items
    .map(
      (o) => `
      <tr>
        <td class="mono">${escapeHtml(o.event_type)}<div class="muted" style="font-size:11px;">${escapeHtml(o.video_id)}</div></td>
        <td><span class="badge badge-${o.status === 'delivered' ? 'ok' : o.status === 'dead_letter' ? 'err' : 'info'} mono">${escapeHtml(o.status)}</span></td>
        <td class="mono">${o.attempts}/${o.max_attempts}</td>
        <td class="mono wrap-cell">${escapeHtml(o.target_url)}</td>
        <td class="mono wrap-cell">${o.last_error ? `<span class="text-danger">${escapeHtml(o.last_error)}</span>` : '<span class="muted">—</span>'}</td>
        <td class="right-cell">
          ${
            canOperate && (o.status === 'dead_letter' || o.status === 'delivered')
              ? `<button type="button" class="btn btn-secondary btn-xs" data-replay-outbox="${escapeHtml(o.id)}">Replay</button>`
              : '<span class="muted">—</span>'
          }
        </td>
      </tr>`,
    )
    .join('');
}
