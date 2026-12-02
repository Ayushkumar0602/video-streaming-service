import { el, escapeHtml, fmtDate } from '../api.js';

export function bindJobsView(ctx) {
  el('jobs-filter-status')?.addEventListener('change', () => refreshJobs(ctx));
  el('jobs-search-input')?.addEventListener('input', () => renderJobs(ctx.state.jobs, ctx.state.whoami));
  el('jobs-refresh-btn')?.addEventListener('click', () => refreshJobs(ctx));

  el('jobs-tbody')?.addEventListener('click', async (ev) => {
    const retryBtn = ev.target.closest('button[data-job-retry]');
    const cancelBtn = ev.target.closest('button[data-job-cancel]');
    if (retryBtn) {
      const id = retryBtn.getAttribute('data-job-retry');
      try {
        await ctx.api.retryJob(id);
        ctx.notify('ok', `Job ${id} re-queued.`);
        await refreshJobs(ctx);
      } catch (err) {
        ctx.notify('error', `Retry failed: ${err.message}`);
      }
      return;
    }
    if (cancelBtn) {
      const id = cancelBtn.getAttribute('data-job-cancel');
      ctx.confirm('Cancel Transcode Job', `Cancel active job ${id}?`, async () => {
        try {
          await ctx.api.cancelJob(id);
          ctx.notify('ok', `Job ${id} cancelled.`);
          await refreshJobs(ctx);
        } catch (err) {
          ctx.notify('error', `Cancel failed: ${err.message}`);
        }
      });
    }
  });
}

export async function refreshJobs(ctx) {
  const status = el('jobs-filter-status')?.value || '';
  const jobs = await ctx.api.listJobs(status, 150);
  ctx.state.jobs = jobs || [];
  renderJobs(ctx.state.jobs, ctx.state.whoami);
}

export function renderJobs(jobs, whoami) {
  const tbody = el('jobs-tbody');
  if (!tbody) return;
  const canOperate = whoami?.permissions?.manage_jobs !== false;
  const q = (el('jobs-search-input')?.value || '').trim().toLowerCase();
  const filtered = (jobs || []).filter((j) => {
    if (!q) return true;
    return (
      String(j.job_id || '').toLowerCase().includes(q) ||
      String(j.video_id || '').toLowerCase().includes(q) ||
      String(j.claimed_by || '').toLowerCase().includes(q)
    );
  });

  if (!filtered.length) {
    tbody.innerHTML = `<tr><td colspan="7" class="muted center-cell">No matching jobs found.</td></tr>`;
    return;
  }

  tbody.innerHTML = filtered
    .map((j) => {
      const st = String(j.status || 'queued');
      const cls = st === 'completed' ? 'ok' : st === 'failed' ? 'err' : st === 'running' ? 'info' : 'warn';
      const canRetry = canOperate && (st === 'failed' || st === 'cancelled' || (st === 'queued' && !j.claimed_by));
      const canCancel = canOperate && (st === 'queued' || st === 'running');
      return `
        <tr>
          <td class="mono">${escapeHtml(j.job_id)}</td>
          <td class="mono">${escapeHtml(j.video_id)}</td>
          <td>
            <span class="badge badge-${cls} mono">${escapeHtml(st)}</span>
            ${j.stage_detail ? `<div class="muted mono">${escapeHtml(j.stage_detail)}</div>` : ''}
          </td>
          <td>
            <div class="progress-inline">
              <div class="progress-track"><div class="progress-fill" style="width:${Number(j.progress_pct || 0)}%"></div></div>
              <span class="mono">${Number(j.progress_pct || 0)}%</span>
            </div>
          </td>
          <td class="mono">${Number(j.attempt || 0)}/${Number(j.max_attempts || 3)}${
        j.claimed_by ? `<div class="muted">${escapeHtml(j.claimed_by)}</div>` : ''
      }</td>
          <td class="muted">${j.last_error ? `<span class="text-danger">${escapeHtml(j.last_error)}</span>` : fmtDate(j.updated_at)}</td>
          <td class="right-cell">
            ${
              canRetry
                ? `<button type="button" class="btn btn-secondary btn-xs" data-job-retry="${escapeHtml(j.job_id)}">Retry</button>`
                : ''
            }
            ${
              canCancel
                ? `<button type="button" class="btn btn-danger-ghost btn-xs" data-job-cancel="${escapeHtml(j.job_id)}">Cancel</button>`
                : ''
            }
            ${!canRetry && !canCancel ? `<span class="muted">—</span>` : ''}
          </td>
        </tr>`;
    })
    .join('');
}
