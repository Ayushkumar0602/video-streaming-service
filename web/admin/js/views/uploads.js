import { el, escapeHtml, fmtDate } from '../api.js';
import { fmtBytes, fmtRelTime } from '../components/charts.mjs';
import { openVideoTimelineDrawer } from '../components/drawer.js';

export function bindUploadsView(ctx) {
  el('uploads-status-filter')?.addEventListener('change', () => refreshUploads(ctx));
  el('uploads-refresh-btn')?.addEventListener('click', () => refreshUploads(ctx));

  el('uploads-tbody')?.addEventListener('click', (ev) => {
    const inspectBtn = ev.target.closest('button[data-timeline-vid]');
    if (inspectBtn) {
      openVideoTimelineDrawer(ctx, inspectBtn.getAttribute('data-timeline-vid'));
      return;
    }

    const abortBtn = ev.target.closest('button[data-abort-upload]');
    if (!abortBtn) return;
    const uploadId = abortBtn.getAttribute('data-abort-upload');
    const videoId = abortBtn.getAttribute('data-upload-video') || uploadId;
    ctx.confirm(
      'Abort Active Upload',
      `Abort upload session ${uploadId} (video ${videoId}), cancel multipart storage parts, and enqueue cleanup?`,
      async () => {
        try {
          await ctx.api.abortUpload(uploadId);
          ctx.notify('ok', `Upload ${uploadId} aborted and queued for cleanup.`);
          await refreshUploads(ctx);
        } catch (err) {
          ctx.notify('error', `Abort failed: ${err.message}`);
        }
      },
    );
  });
}

export async function refreshUploads(ctx) {
  const status = el('uploads-status-filter')?.value || '';
  const tbody = el('uploads-tbody');
  if (!tbody) return;

  try {
    const uploads = await ctx.api.listUploads(status, 100);
    renderUploadsTable(uploads || [], ctx.state.whoami);
    renderUploadSummaryStrip(uploads || []);
  } catch (err) {
    tbody.innerHTML = `<tr><td colspan="8" class="muted center-cell">Failed loading uploads: ${escapeHtml(err.message)}</td></tr>`;
  }
}

function renderUploadSummaryStrip(uploads) {
  const counts = { active: 0, stalled: 0, expired: 0, completed: 0 };
  for (const u of uploads) {
    if (u.is_expired) counts.expired += 1;
    else if (u.is_stalled) counts.stalled += 1;
    else if (u.completed) counts.completed += 1;
    else counts.active += 1;
  }
  if (el('uploads-stat-active')) el('uploads-stat-active').textContent = String(counts.active);
  if (el('uploads-stat-stalled')) el('uploads-stat-stalled').textContent = String(counts.stalled);
  if (el('uploads-stat-expired')) el('uploads-stat-expired').textContent = String(counts.expired);
  if (el('uploads-stat-completed')) el('uploads-stat-completed').textContent = String(counts.completed);
}

function renderUploadsTable(uploads, whoami) {
  const tbody = el('uploads-tbody');
  if (!tbody) return;
  const canOperate = whoami?.permissions?.operate_jobs !== false;

  if (!uploads.length) {
    tbody.innerHTML = `<tr><td colspan="8" class="muted center-cell">No upload sessions match this filter.</td></tr>`;
    return;
  }

  tbody.innerHTML = uploads
    .map((u) => {
      const stateBadge = u.is_expired
        ? '<span class="badge badge-err mono">EXPIRED</span>'
        : u.is_stalled
          ? '<span class="badge badge-warn mono">STALLED</span>'
          : u.completed
            ? '<span class="badge badge-ok mono">COMPLETED</span>'
            : '<span class="badge badge-info mono">UPLOADING</span>';
      const title = u.title || u.original_filename || u.video_id;
      const pct = Math.max(0, Math.min(100, Number(u.progress_pct || 0)));
      const lastAct = u.last_activity_at || u.updated_at;
      const canAbort = canOperate && !u.completed;

      return `
        <tr>
          <td>
            <div style="font-weight:600;">${escapeHtml(title)}</div>
            <div class="mono muted" style="font-size:11px;">${escapeHtml(u.upload_id)}</div>
          </td>
          <td>${stateBadge}</td>
          <td class="mono">${escapeHtml(u.upload_strategy)}</td>
          <td class="mono">${escapeHtml(u.storage_location)}</td>
          <td style="min-width:170px;">
            <div class="progress-inline">
              <div class="progress-track"><div class="progress-fill ${u.is_stalled ? 'warn' : u.is_expired ? 'err' : ''}" style="width:${pct}%"></div></div>
              <span class="mono">${pct}%</span>
            </div>
            <div class="mono muted" style="font-size:11px;">${escapeHtml(fmtBytes(u.received_bytes))} / ${escapeHtml(fmtBytes(u.total_bytes))} · ${u.parts_completed} parts</div>
          </td>
          <td class="mono muted">${escapeHtml(fmtRelTime(lastAct))}</td>
          <td class="mono muted">${escapeHtml(fmtDate(u.expires_at))}</td>
          <td class="right-cell">
            <button type="button" class="btn btn-secondary btn-xs" data-timeline-vid="${escapeHtml(u.video_id)}">Logs</button>
            ${
              canAbort
                ? `<button type="button" class="btn btn-danger-ghost btn-xs" data-abort-upload="${escapeHtml(u.upload_id)}" data-upload-video="${escapeHtml(u.video_id)}">Abort</button>`
                : ''
            }
          </td>
        </tr>`;
    })
    .join('');
}
