import { el, escapeHtml, fmtDate } from '../api.js';
import { fmtBytes, renderPipelineFunnelSvg, renderStorageGaugeSvg } from '../components/charts.mjs';
import { openVideoTimelineDrawer } from '../components/drawer.js';

export function computeAggregatedStagingTelemetry(overview = {}, workers = []) {
  const list = Array.isArray(workers) ? workers : [];
  const withTelemetry = list.filter(
    (w) => Number(w?.total_staging_bytes ?? w?.staging_total_bytes ?? 0) > 0
  );
  const activeWorkers = withTelemetry.filter((w) => !w.is_stale);
  const sourceWorkers = activeWorkers.length ? activeWorkers : withTelemetry;

  let totalBytes = 0;
  let freeBytes = 0;
  let usedBytes = 0;
  let workerPressure = false;

  for (const w of sourceWorkers) {
    const t = Math.max(0, Number(w.total_staging_bytes ?? w.staging_total_bytes ?? 0));
    const f = Math.max(
      0,
      Number(
        w.free_staging_bytes ??
          w.staging_free_bytes ??
          (w.staging_used_bytes != null ? Math.max(0, t - Number(w.staging_used_bytes)) : 0)
      )
    );
    const u =
      w.staging_used_bytes != null
        ? Math.max(0, Number(w.staging_used_bytes))
        : Math.max(0, t - f);
    totalBytes += t;
    freeBytes += f;
    usedBytes += u;
    if (w.staging_under_pressure) workerPressure = true;
  }

  if (sourceWorkers.length === 0) {
    totalBytes = Math.max(0, Number(overview.staging_total_bytes ?? 0));
    freeBytes = Math.max(0, Number(overview.staging_free_bytes ?? 0));
    usedBytes =
      overview.staging_used_bytes != null
        ? Math.max(0, Number(overview.staging_used_bytes))
        : Math.max(0, totalBytes - freeBytes);
    if (totalBytes === 0 && (usedBytes > 0 || freeBytes > 0)) {
      totalBytes = usedBytes + freeBytes;
    }
  }

  const underPressure = Boolean(
    overview.staging_pressure_active || overview.staging_under_pressure || workerPressure
  );

  const usedPct = totalBytes > 0 ? Math.min(100, Math.round((usedBytes / totalBytes) * 100)) : 0;
  const isApiSplit = String(overview.server_mode || '').toLowerCase() === 'api';
  const scopeNote =
    sourceWorkers.length > 0
      ? `Aggregated across ${sourceWorkers.length} worker node(s)${isApiSplit ? ' (API split mode)' : ''}`
      : isApiSplit
        ? 'API split mode — awaiting active worker heartbeat staging telemetry'
        : 'No worker staging telemetry reported yet';

  return {
    workerCount: sourceWorkers.length,
    totalBytes,
    freeBytes,
    usedBytes,
    usedPct,
    underPressure,
    scopeNote,
  };
}

export function renderStagingMeterHtml(overview = {}, workers = []) {
  const agg = computeAggregatedStagingTelemetry(overview, workers);
  const badgeClass = agg.underPressure ? 'badge-err' : agg.totalBytes > 0 ? 'badge-ok' : 'badge-neutral';
  const badgeText = agg.underPressure ? 'PRESSURE' : agg.totalBytes > 0 ? 'Healthy' : 'No Telemetry';

  return `
    <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-bottom:8px;">
      <span class="muted" style="font-size:12px;">${escapeHtml(agg.scopeNote)}</span>
      <span class="badge ${badgeClass} mono">${badgeText}</span>
    </div>
    ${
      agg.totalBytes > 0
        ? `${renderStorageGaugeSvg(agg.freeBytes, agg.totalBytes)}
           <div class="muted mono" style="font-size:11px;margin-top:6px;display:flex;gap:12px;flex-wrap:wrap;">
             <span>Used: ${escapeHtml(fmtBytes(agg.usedBytes))}</span>
             <span>Free: ${escapeHtml(fmtBytes(agg.freeBytes))}</span>
             <span>Total: ${escapeHtml(fmtBytes(agg.totalBytes))}</span>
           </div>`
        : `<div class="muted mono" style="font-size:12px;">Used: ${escapeHtml(fmtBytes(agg.usedBytes))} · Free: ${escapeHtml(fmtBytes(agg.freeBytes))} (connect a worker or check Worker Fleet)</div>`
    }
  `;
}

export function renderOverview(ctx, snapshot, jobs = [], uploads = [], workers = []) {
  renderKpis(snapshot);
  renderCharts(snapshot, workers);
  renderLiveActivity(uploads, jobs, ctx);
  renderCostHints(snapshot.cost_hints || []);
}

function renderKpis(ov) {
  const q = ov.queue || {};
  const u = ov.uploads || {};
  const v = ov.videos || {};
  const zombies = Number(ov.zombie_leases || 0);
  const deadDel = Number(ov.deletion_dead_letter || 0);
  const outFailed = Number(ov.outbox_failed || 0);
  const onlineWorkers = Number(ov.online_workers || 0);

  if (el('ov-updated-at')) el('ov-updated-at').textContent = `Updated: ${fmtDate(ov.generated_at)}`;
  if (el('ov-kpi-videos')) el('ov-kpi-videos').textContent = `${v.ready ?? 0} / ${v.total ?? 0}`;
  if (el('ov-kpi-videos-sub')) {
    el('ov-kpi-videos-sub').textContent = `${v.processing ?? 0} processing · ${v.failed ?? 0} failed`;
  }

  if (el('ov-kpi-workers')) el('ov-kpi-workers').textContent = String(onlineWorkers);
  if (el('ov-kpi-workers-sub')) {
    el('ov-kpi-workers-sub').textContent = `${q.running ?? 0} running · ${q.active_leases ?? 0} healthy leases`;
  }

  if (el('ov-kpi-uploads')) el('ov-kpi-uploads').textContent = String(u.active_sessions ?? 0);
  if (el('ov-kpi-uploads-sub')) {
    el('ov-kpi-uploads-sub').textContent = `${u.expired_uncleaned ?? 0} expired uncleaned`;
  }

  const alerts = zombies + deadDel + outFailed;
  if (el('ov-kpi-alerts')) {
    el('ov-kpi-alerts').textContent = String(alerts);
    el('ov-kpi-alerts').style.color = alerts > 0 ? '#f87171' : '#22c55e';
  }
  if (el('ov-kpi-alerts-sub')) {
    el('ov-kpi-alerts-sub').textContent = `${zombies} zombie · ${deadDel} dead del · ${outFailed} outbox err`;
  }
}

function renderCharts(ov, workers = []) {
  const funnel = el('ov-pipeline-funnel');
  if (funnel) {
    funnel.innerHTML = renderPipelineFunnelSvg(ov);
  }
  const q = ov.queue || {};
  const queueMetrics = el('ov-queue-summary-pills');
  if (queueMetrics) {
    queueMetrics.innerHTML = `
      <span class="badge badge-info mono">Queued: ${q.queued ?? 0}</span>
      <span class="badge badge-ok mono">Completed: ${q.completed ?? 0}</span>
      <span class="badge badge-err mono">Failed: ${q.failed ?? 0}</span>
      <span class="badge badge-neutral mono">Oldest Wait: ${q.oldest_queued_age_secs != null ? `${q.oldest_queued_age_secs}s` : '0s'}</span>
      <span class="badge ${ov.staging_pressure_active ? 'badge-err' : 'badge-ok'} mono">Staging: ${ov.staging_pressure_active ? 'PRESSURE' : 'Healthy'}</span>
    `;
  }
  const stagingMeter = el('ov-staging-meter');
  if (stagingMeter) {
    stagingMeter.innerHTML = renderStagingMeterHtml(ov, workers);
  }
}

function renderLiveActivity(uploads, jobs, ctx) {
  const upList = el('ov-live-uploads-list');
  if (upList) {
    if (!uploads.length) {
      upList.innerHTML = '<div class="muted" style="font-size:12px;">No active uploads right now.</div>';
    } else {
      upList.innerHTML = uploads
        .slice(0, 5)
        .map(
          (u) => `
          <div class="mini-activity-row">
            <div>
              <div style="font-weight:600;">${escapeHtml(u.title || u.original_filename || u.video_id)}</div>
              <div class="mono muted" style="font-size:11px;">${escapeHtml(u.upload_strategy)} · ${escapeHtml(u.storage_location)} · ${escapeHtml(fmtBytes(u.received_bytes))} / ${escapeHtml(fmtBytes(u.total_bytes))}</div>
            </div>
            <span class="badge badge-info mono">${u.progress_pct ?? 0}%</span>
          </div>`,
        )
        .join('');
    }
  }

  const jobList = el('ov-live-jobs-list');
  if (jobList) {
    if (!jobs.length) {
      jobList.innerHTML = '<div class="muted" style="font-size:12px;">No recent transcode jobs.</div>';
    } else {
      jobList.innerHTML = jobs
        .slice(0, 5)
        .map(
          (j) => `
          <div class="mini-activity-row">
            <div>
              <div class="mono" style="font-weight:600;">${escapeHtml(j.video_id)}</div>
              <div class="mono muted" style="font-size:11px;">${escapeHtml(j.stage_detail || j.status)} · ${escapeHtml(j.claimed_by || 'unclaimed')}</div>
            </div>
            <div style="display:flex; gap:6px; align-items:center;">
              <span class="badge ${j.is_lease_expired ? 'badge-warn' : j.status === 'completed' ? 'badge-ok' : j.status === 'failed' ? 'badge-err' : 'badge-info'} mono">
                ${escapeHtml(j.is_lease_expired ? 'ZOMBIE' : j.status)}
              </span>
              <button type="button" class="btn btn-secondary btn-xs" data-ov-timeline="${escapeHtml(j.video_id)}">Logs</button>
            </div>
          </div>`,
        )
        .join('');

      jobList.querySelectorAll('button[data-ov-timeline]').forEach((btn) => {
        btn.addEventListener('click', () =>
          openVideoTimelineDrawer(ctx, btn.getAttribute('data-ov-timeline')),
        );
      });
    }
  }
}

function renderCostHints(hints) {
  const countBadge = el('ov-cost-count');
  if (countBadge) countBadge.textContent = String(hints.length);
  const container = el('ov-cost-hints');
  if (!container) return;
  if (!hints.length) {
    container.innerHTML = `
      <div class="hint-card hint-ok">
        <strong>Optimal Runtime Posture</strong>
        <div class="muted">No uncleaned expired uploads, staging pressure, or duplicate proxy egress warnings detected.</div>
      </div>`;
    return;
  }

  container.innerHTML = hints
    .map(
      (h) => `
      <div class="hint-card hint-${h.severity === 'critical' ? 'critical' : 'warning'}">
        <div class="panel-head">
          <strong>${escapeHtml(h.code)}</strong>
          <span class="badge ${h.severity === 'critical' ? 'badge-err' : 'badge-warn'} mono">${escapeHtml(h.severity)}</span>
        </div>
        <div>${escapeHtml(h.message)}</div>
        <div class="muted" style="margin-top:6px;"><em>Recommendation:</em> ${escapeHtml(h.recommendation)}</div>
      </div>`,
    )
    .join('');
}
