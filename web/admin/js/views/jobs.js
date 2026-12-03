import { el, escapeHtml, fmtDate } from '../api.js';
import { openVideoTimelineDrawer } from '../components/drawer.js';

export function bindJobsView(ctx) {
  el('jobs-filter-status')?.addEventListener('change', () => refreshJobs(ctx));
  el('jobs-search-input')?.addEventListener('input', () => renderFilteredJobs(ctx));
  el('jobs-refresh-btn')?.addEventListener('click', () => refreshJobs(ctx));

  el('jobs-tbody')?.addEventListener('click', (ev) => {
    const timelineBtn = ev.target.closest('button[data-timeline-vid]');
    if (timelineBtn) {
      openVideoTimelineDrawer(ctx, timelineBtn.getAttribute('data-timeline-vid'));
      return;
    }

    const retryBtn = ev.target.closest('button[data-retry-job]');
    if (retryBtn) {
      const id = retryBtn.getAttribute('data-retry-job');
      ctx.confirm('Retry Transcode Job', `Reset job ${id} to queued and re-dispatch immediately?`, async () => {
        try {
          await ctx.api.retryJob(id);
          ctx.notify('ok', `Job ${id} re-queued.`);
          await refreshJobs(ctx);
        } catch (err) {
          ctx.notify('error', `Retry failed: ${err.message}`);
        }
      });
      return;
    }

    const cancelBtn = ev.target.closest('button[data-cancel-job]');
    if (cancelBtn) {
      const id = cancelBtn.getAttribute('data-cancel-job');
      ctx.confirm('Cancel Transcode Job', `Cancel job ${id} and stop active workers processing this video?`, async () => {
        try {
          await ctx.api.cancelJob(id);
          ctx.notify('ok', `Cancellation issued for job ${id}.`);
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
  const tbody = el('jobs-tbody');
  if (!tbody) return;

  try {
    const jobs = await ctx.api.listJobs(status, 150);
    ctx.state.jobs = jobs || [];
    renderFilteredJobs(ctx);
  } catch (err) {
    tbody.innerHTML = `<tr><td colspan="7" class="muted center-cell">Failed loading jobs: ${escapeHtml(err.message)}</td></tr>`;
  }
}

function renderFilteredJobs(ctx) {
  const q = (el('jobs-search-input')?.value || '').trim().toLowerCase();
  const rows = ctx.state.jobs || [];
  const filtered = q
    ? rows.filter(
        (j) =>
          (j.job_id || '').toLowerCase().includes(q) ||
          (j.video_id || '').toLowerCase().includes(q) ||
          (j.claimed_by || '').toLowerCase().includes(q) ||
          (j.stage_detail || '').toLowerCase().includes(q),
      )
    : rows;
  renderJobsTable(filtered, ctx.state.whoami);
}

function jobBadgeClass(job) {
  if (job.is_lease_expired) return 'badge-warn zombie-pulse';
  switch (job.status) {
    case 'completed':
      return 'badge-ok';
    case 'running':
    case 'queued':
      return 'badge-info';
    case 'failed':
      return 'badge-err';
    default:
      return 'badge-neutral';
  }
}

function renderJobsTable(jobs, whoami) {
  const tbody = el('jobs-tbody');
  if (!tbody) return;
  const canOperate = whoami?.permissions?.operate_jobs !== false;

  if (!jobs.length) {
    tbody.innerHTML = `<tr><td colspan="7" class="muted center-cell">No transcode jobs matching current filter.</td></tr>`;
    return;
  }

  tbody.innerHTML = jobs
    .map((j) => {
      const canRetry = canOperate && (j.status === 'failed' || j.status === 'cancelled' || (j.status === 'queued' && !j.claimed_by));
      const canCancel = canOperate && (j.status === 'queued' || j.status === 'running');
      const statusLabel = j.is_lease_expired ? 'ZOMBIE LEASE' : j.status;
      return `
      <tr class="${j.is_lease_expired ? 'row-zombie' : ''}">
        <td class="mono">${escapeHtml(j.job_id)}</td>
        <td class="mono">${escapeHtml(j.video_id)}</td>
        <td>
          <span class="badge ${jobBadgeClass(j)} mono">${escapeHtml(statusLabel)}</span>
          ${j.is_lease_expired && j.lease_expires_at ? `<div class="muted mono" style="font-size:11px; margin-top:2px;">expired ${escapeHtml(fmtDate(j.lease_expires_at))}</div>` : ''}
        </td>
        <td class="mono">${j.attempt} / ${j.max_attempts} · ${j.progress_pct}%<div class="muted" style="font-size:11px;">${escapeHtml(j.stage_detail || '—')}</div></td>
        <td class="mono muted">${escapeHtml(j.claimed_by || '—')}<br>${escapeHtml(fmtDate(j.updated_at))}</td>
        <td class="mono wrap-cell">${j.last_error ? `<span class="text-danger">${escapeHtml(j.last_error)}</span>` : '<span class="muted">—</span>'}</td>
        <td class="right-cell">
          <button type="button" class="btn btn-secondary btn-xs" data-timeline-vid="${escapeHtml(j.video_id)}">Timeline</button>
          ${canRetry ? `<button type="button" class="btn btn-primary btn-xs" data-retry-job="${escapeHtml(j.job_id)}">Retry</button>` : ''}
          ${canCancel ? `<button type="button" class="btn btn-danger-ghost btn-xs" data-cancel-job="${escapeHtml(j.job_id)}">Cancel</button>` : ''}
        </td>
      </tr>`;
    })
    .join('');
}
