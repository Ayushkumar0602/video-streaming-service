import { el, escapeHtml, fmtDate } from '../api.js';

export function renderOverview(overview, jobs, storageStatus) {
  if (!overview) return;
  const q = overview.queue || {};
  const v = overview.videos || {};
  const u = overview.uploads || {};
  const hints = overview.cost_hints || [];

  el('ov-kpi-queue').textContent = String((q.queued || 0) + (q.running || 0));
  el('ov-kpi-queue-sub').textContent = `${q.queued || 0} queued · ${q.running || 0} running · ${q.failed || 0} failed`;

  el('ov-kpi-videos').textContent = String(v.ready || 0);
  el('ov-kpi-videos-sub').textContent = `${v.total || 0} total · ${v.processing || 0} processing`;

  el('ov-kpi-uploads').textContent = String(u.active_sessions || 0);
  el('ov-kpi-uploads-sub').textContent = `${u.expired_uncleaned || 0} expired uncleaned`;

  const stagingOk = !overview.staging_pressure_active;
  el('ov-kpi-staging').textContent = stagingOk ? 'Healthy' : 'Pressure';
  el('ov-kpi-staging').className = `kpi-value ${stagingOk ? 'text-ok' : 'text-danger'}`;
  el('ov-kpi-staging-sub').textContent = `Default storage: ${overview.active_default_storage || storageStatus?.active_upload_target || 'local'}`;

  el('ov-cost-count').textContent = String(hints.length);
  const hintsBox = el('ov-cost-hints');
  if (!hints.length) {
    hintsBox.innerHTML = `<div class="empty-state">No cost or capacity warnings right now. Cluster looks well-tuned.</div>`;
  } else {
    hintsBox.innerHTML = hints
      .map(
        (h) => `
      <div class="hint-card severity-${escapeHtml(h.severity || 'info')}">
        <div class="hint-top">
          <span class="badge badge-${h.severity === 'warning' ? 'warn' : 'info'} mono">${escapeHtml(h.code)}</span>
          ${h.profile_id ? `<span class="badge badge-neutral mono">${escapeHtml(h.profile_id)}</span>` : ''}
        </div>
        <div class="hint-msg">${escapeHtml(h.message)}</div>
        <div class="hint-rec muted">${escapeHtml(h.recommendation)}</div>
      </div>`
      )
      .join('');
  }

  const recent = (jobs || []).slice(0, 6);
  const recentEl = el('ov-recent-jobs');
  if (!recent.length) {
    recentEl.innerHTML = `<tr><td colspan="5" class="muted center-cell">No transcode jobs recorded yet.</td></tr>`;
  } else {
    recentEl.innerHTML = recent
      .map((j) => {
        const st = String(j.status || 'queued');
        const cls = st === 'completed' ? 'ok' : st === 'failed' ? 'err' : st === 'running' ? 'info' : 'warn';
        return `
          <tr>
            <td class="mono">${escapeHtml(j.job_id.slice(0, 12))}…</td>
            <td class="mono">${escapeHtml(j.video_id.slice(0, 12))}…</td>
            <td><span class="badge badge-${cls} mono">${escapeHtml(st)}</span></td>
            <td>
              <div class="progress-inline">
                <div class="progress-track"><div class="progress-fill" style="width:${Number(j.progress_pct || 0)}%"></div></div>
                <span class="mono">${Number(j.progress_pct || 0)}%</span>
              </div>
            </td>
            <td class="muted">${escapeHtml(fmtDate(j.updated_at))}</td>
          </tr>`;
      })
      .join('');
  }
}
