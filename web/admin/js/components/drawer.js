import { el, escapeHtml, fmtDate } from '../api.js';
import { fmtDurationMs, renderStageTimingBarSvg } from './charts.mjs';

let activeDrawerReqId = 0;

export function bindTimelineDrawer() {
  el('drawer-close-btn')?.addEventListener('click', closeTimelineDrawer);
  el('timeline-drawer-backdrop')?.addEventListener('click', (ev) => {
    if (ev.target === el('timeline-drawer-backdrop')) closeTimelineDrawer();
  });
}

export function closeTimelineDrawer() {
  activeDrawerReqId += 1;
  el('timeline-drawer-backdrop')?.classList.add('hidden');
}

export async function openVideoTimelineDrawer(ctx, videoId) {
  const reqId = ++activeDrawerReqId;
  const backdrop = el('timeline-drawer-backdrop');
  const body = el('timeline-drawer-body');
  const titleEl = el('drawer-video-title');
  const subEl = el('drawer-video-sub');
  if (!backdrop || !body) return;

  if (titleEl) titleEl.textContent = `Video Timeline: ${videoId}`;
  if (subEl) subEl.textContent = 'Loading stages, jobs, and cross-node logs…';
  body.innerHTML = '<div class="muted" style="padding:18px;">Fetching video timeline…</div>';
  backdrop.classList.remove('hidden');

  try {
    const data = await ctx.api.getVideoTimeline(videoId);
    if (reqId !== activeDrawerReqId || backdrop.classList.contains('hidden')) return;
    const v = data.video || {};
    const jobs = Array.isArray(data.jobs) ? data.jobs : [];
    const logs = Array.isArray(data.logs) ? data.logs : [];
    const timings = data.stage_timings || {};

    if (titleEl) titleEl.textContent = v.title || v.original_filename || v.id || videoId;
    if (subEl) {
      subEl.textContent = `${v.id} · status=${v.status} · storage=${v.storage_location} · ${v.progress_pct ?? 0}%`;
    }

    const totalMs = Object.values(timings).reduce((acc, n) => acc + (Number(n) || 0), 0);
    const jobRows = jobs.length
      ? jobs
          .map(
            (j) => `
        <div class="drawer-job-card">
          <div class="drawer-job-head">
            <span class="mono">${escapeHtml(j.job_id)}</span>
            <span class="badge ${j.is_lease_expired ? 'badge-warn' : j.status === 'completed' ? 'badge-ok' : j.status === 'failed' ? 'badge-err' : 'badge-info'} mono">
              ${escapeHtml(j.is_lease_expired ? 'ZOMBIE LEASE' : j.status)}
            </span>
          </div>
          <div class="muted mono" style="font-size:11px; margin-top:4px;">
            Attempt ${j.attempt}/${j.max_attempts} · Worker: ${escapeHtml(j.claimed_by || 'unclaimed')} · Updated: ${escapeHtml(fmtDate(j.updated_at))}
          </div>
          ${j.last_error ? `<div class="drawer-error mono">${escapeHtml(j.last_error)}</div>` : ''}
        </div>`,
          )
          .join('')
      : '<p class="muted">No transcode job rows recorded.</p>';

    const logRows = logs.length
      ? logs
          .map(
            (l) => `
        <div class="exec-log-row level-${escapeHtml((l.level || 'info').toLowerCase())}">
          <div class="exec-log-meta mono">
            <span class="badge badge-${l.level === 'ERROR' ? 'err' : l.level === 'WARN' ? 'warn' : 'neutral'}">${escapeHtml(l.level)}</span>
            <span>${escapeHtml(l.component)}${l.stage ? ` / ${escapeHtml(l.stage)}` : ''}</span>
            <span class="muted">${escapeHtml(fmtDate(l.occurred_at))}</span>
          </div>
          <div class="exec-log-msg mono">${escapeHtml(l.message)}</div>
        </div>`,
          )
          .join('')
      : '<p class="muted">No persisted execution logs for this asset yet.</p>';

    body.innerHTML = `
      <div class="drawer-section">
        <div class="panel-head">
          <h3>Asset State</h3>
          <span class="badge badge-${v.status === 'ready' ? 'ok' : v.status === 'failed' ? 'err' : 'info'} mono">${escapeHtml(v.status || '—')}</span>
        </div>
        <div class="drawer-kv mono">
          <div><span class="muted">Storage:</span> ${escapeHtml(v.storage_location || '—')}</div>
          <div><span class="muted">Resolution:</span> ${v.source_width && v.source_height ? `${v.source_width}×${v.source_height}` : '—'}</div>
          <div><span class="muted">Stage Detail:</span> ${escapeHtml(v.stage_detail || '—')}</div>
          <div><span class="muted">Total Pipeline:</span> ${escapeHtml(fmtDurationMs(totalMs))}</div>
        </div>
        ${v.error_message ? `<div class="drawer-error mono" style="margin-top:8px;">${escapeHtml(v.error_message)}</div>` : ''}
      </div>

      <div class="drawer-section">
        <h3>Per-Stage Timing Breakdown</h3>
        ${renderStageTimingBarSvg(timings)}
      </div>

      <div class="drawer-section">
        <h3>Transcode Jobs (${jobs.length})</h3>
        <div class="drawer-stack">${jobRows}</div>
      </div>

      <div class="drawer-section">
        <h3>Cross-Node Execution Logs (${logs.length})</h3>
        <div class="drawer-stack">${logRows}</div>
      </div>
    `;
  } catch (err) {
    if (subEl) subEl.textContent = 'Failed loading timeline';
    body.innerHTML = `<div class="drawer-error mono">${escapeHtml(err.message)}</div>`;
  }
}
