import { el, escapeHtml, fmtDate } from '../api.js';
import { renderStageTimingBarSvg, safeParseJson } from '../components/charts.mjs';
import { openVideoTimelineDrawer } from '../components/drawer.js';

export function bindVideosView(ctx) {
  el('videos-status-filter')?.addEventListener('change', () => refreshVideos(ctx));
  el('videos-search-input')?.addEventListener('input', () => refreshVideos(ctx));
  el('videos-refresh-btn')?.addEventListener('click', () => refreshVideos(ctx));

  el('videos-tbody')?.addEventListener('click', (ev) => {
    const btn = ev.target.closest('button[data-timeline-vid]');
    if (!btn) return;
    openVideoTimelineDrawer(ctx, btn.getAttribute('data-timeline-vid'));
  });
}

export async function refreshVideos(ctx) {
  const status = el('videos-status-filter')?.value || '';
  const search = (el('videos-search-input')?.value || '').trim().toLowerCase();
  const tbody = el('videos-tbody');
  if (!tbody) return;

  try {
    const rows = await ctx.api.listVideos(status, 150);
    const filtered = search
      ? (rows || []).filter(
          (v) =>
            (v.title || '').toLowerCase().includes(search) ||
            (v.id || '').toLowerCase().includes(search) ||
            (v.original_filename || '').toLowerCase().includes(search) ||
            (v.storage_location || '').toLowerCase().includes(search),
        )
      : rows || [];
    renderVideosTable(filtered);
  } catch (err) {
    tbody.innerHTML = `<tr><td colspan="7" class="muted center-cell">Failed loading videos: ${escapeHtml(err.message)}</td></tr>`;
  }
}

function videoBadgeClass(status) {
  switch (status) {
    case 'ready':
      return 'badge-ok';
    case 'failed':
      return 'badge-err';
    case 'processing':
    case 'queued':
      return 'badge-info';
    case 'uploading':
    case 'deleting':
      return 'badge-warn';
    default:
      return 'badge-neutral';
  }
}

function renderVideosTable(videos) {
  const tbody = el('videos-tbody');
  if (!tbody) return;

  if (!videos.length) {
    tbody.innerHTML = `<tr><td colspan="7" class="muted center-cell">No videos match the current filters.</td></tr>`;
    return;
  }

  tbody.innerHTML = videos
    .map((v) => {
      const timings = safeParseJson(v.stage_timings_json, {});
      const resLabel =
        v.source_width && v.source_height ? `${v.source_width}×${v.source_height}` : '—';
      const durLabel = v.duration_secs ? `${Number(v.duration_secs).toFixed(1)}s` : '—';
      const encBadge =
        v.encryption_mode && v.encryption_mode !== 'none'
          ? `<span class="badge badge-warn mono">${escapeHtml(v.encryption_mode)}</span>`
          : '';
      const dashBadge = v.has_dash ? '<span class="badge badge-neutral mono">DASH</span>' : '';

      return `
        <tr>
          <td>
            <div style="font-weight:600;">${escapeHtml(v.title || v.original_filename || v.id)}</div>
            <div class="mono muted" style="font-size:11px;">${escapeHtml(v.id)}${v.tenant_id ? ` · ${escapeHtml(v.tenant_id)}` : ''}</div>
            ${v.error_message ? `<div class="text-danger mono" style="font-size:11px; margin-top:3px;">${escapeHtml(v.error_message)}</div>` : ''}
          </td>
          <td>
            <span class="badge ${videoBadgeClass(v.status)} mono">${escapeHtml(v.status)}</span>
            <div class="muted mono" style="font-size:11px; margin-top:3px;">${v.progress_pct}% ${escapeHtml(v.stage_detail || '')}</div>
          </td>
          <td class="mono">
            <div>${escapeHtml(v.storage_location)}</div>
            <div style="margin-top:3px; display:flex; gap:4px;">${dashBadge}${encBadge}</div>
          </td>
          <td class="mono muted">${escapeHtml(resLabel)}<br>${escapeHtml(durLabel)}</td>
          <td style="min-width:220px;">${renderStageTimingBarSvg(timings)}</td>
          <td class="mono muted">${escapeHtml(fmtDate(v.updated_at))}</td>
          <td class="right-cell">
            <button type="button" class="btn btn-secondary btn-xs" data-timeline-vid="${escapeHtml(v.id)}">Timeline &amp; Logs</button>
          </td>
        </tr>`;
    })
    .join('');
}
