'use strict';

(() => {
  const SESSION_STORAGE_KEY = 'stream_admin_console_session_v1';
  const POLL_INTERVAL_MS = 4000;

  const state = {
    apiBase: window.location.origin,
    token: '',
    rememberSession: false,
    authenticated: false,
    activeSection: 'overview',
    pollEnabled: true,
    pollTimerId: null,
    pollInFlight: false,
    overview: null,
    jobs: [],
    storageStatus: null,
    storageProfiles: [],
    editingProfileId: null,
    editingProfileVersion: null,
    runtimePolicy: null,
    activeManifestYaml: '',
    revisions: [],
    pendingRollbackVersion: null,
    auditEvents: [],
    lastBlueprint: null,
    confirmCallback: null,
  };

  function el(id) {
    return document.getElementById(id);
  }

  function escapeHtml(raw) {
    if (raw === null || raw === undefined) return '';
    return String(raw)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function normalizeBaseUrl(raw) {
    const trimmed = String(raw || '').trim();
    if (!trimmed) return window.location.origin;
    return trimmed.replace(/\/+$/, '');
  }

  function looksLikeJwt(token) {
    const parts = String(token || '').trim().split('.');
    return parts.length === 3 && parts.every((p) => p.length > 0);
  }

  function buildAuthHeaders(token) {
    const t = String(token || '').trim();
    if (!t) return {};
    if (looksLikeJwt(t)) {
      return { Authorization: `Bearer ${t}` };
    }
    return {
      Authorization: `Bearer ${t}`,
      'X-Admin-Token': t,
    };
  }

  function saveSessionIfRequested() {
    if (!state.rememberSession) {
      sessionStorage.removeItem(SESSION_STORAGE_KEY);
      return;
    }
    try {
      sessionStorage.setItem(
        SESSION_STORAGE_KEY,
        JSON.stringify({
          apiBase: state.apiBase,
          token: state.token,
        })
      );
    } catch {
      // Ignore storage quota / privacy mode errors cleanly.
    }
  }

  function clearSessionStorage() {
    try {
      sessionStorage.removeItem(SESSION_STORAGE_KEY);
    } catch {
      // Ignore.
    }
  }

  function loadStoredSession() {
    try {
      const raw = sessionStorage.getItem(SESSION_STORAGE_KEY);
      if (!raw) return null;
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== 'object') return null;
      return {
        apiBase: normalizeBaseUrl(parsed.apiBase || window.location.origin),
        token: typeof parsed.token === 'string' ? parsed.token : '',
      };
    } catch {
      return null;
    }
  }

  function formatTime(iso) {
    if (!iso) return '—';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    return d.toLocaleString();
  }

  function formatAgeSecs(secs) {
    if (secs === null || secs === undefined) return '—';
    const n = Number(secs);
    if (!Number.isFinite(n)) return '—';
    if (n < 60) return `${n}s`;
    if (n < 3600) return `${Math.floor(n / 60)}m ${n % 60}s`;
    const hrs = Math.floor(n / 3600);
    const mins = Math.floor((n % 3600) / 60);
    return `${hrs}h ${mins}m`;
  }

  function setBanner(targetEl, kind, message) {
    if (!targetEl) return;
    if (!message) {
      targetEl.className = 'alert hidden';
      targetEl.textContent = '';
      return;
    }
    const cls =
      kind === 'error'
        ? 'alert alert-error'
        : kind === 'ok'
          ? 'alert alert-ok'
          : kind === 'warn'
            ? 'alert alert-warn'
            : 'alert alert-info';
    targetEl.className = cls;
    targetEl.textContent = message;
  }

  function showGlobalStatus(kind, message) {
    setBanner(el('global-status-banner'), kind, message);
  }

  async function apiFetch(path, options = {}) {
    const url = `${state.apiBase}${path}`;
    const headers = new Headers(options.headers || {});
    const authHeaders = buildAuthHeaders(state.token);
    for (const [k, v] of Object.entries(authHeaders)) {
      if (!headers.has(k)) headers.set(k, v);
    }

    const resp = await fetch(url, {
      ...options,
      headers,
    });

    if (resp.status === 401) {
      if (state.authenticated) {
        handleUnauthorized('Session expired or unauthorized (401). Please sign in again.');
      }
      const errMsg = await extractResponseError(resp);
      throw new Error(errMsg || 'Unauthorized (401)');
    }

    if (!resp.ok) {
      const errMsg = await extractResponseError(resp);
      throw new Error(errMsg || `HTTP ${resp.status} ${resp.statusText}`);
    }

    if (resp.status === 204) {
      return null;
    }

    const contentType = resp.headers.get('content-type') || '';
    if (options.expectText || contentType.includes('yaml') || contentType.includes('text/plain')) {
      return resp.text();
    }
    return resp.json();
  }

  async function extractResponseError(resp) {
    const text = await resp.text();
    if (!text) return `HTTP ${resp.status}`;
    try {
      const parsed = JSON.parse(text);
      if (parsed && typeof parsed.message === 'string' && parsed.message.trim()) {
        return parsed.error ? `${parsed.error}: ${parsed.message}` : parsed.message;
      }
    } catch {
      // Plain text error body.
    }
    return text.slice(0, 320);
  }

  /* ==================== LOGIN GATE & SESSION ==================== */

  function showLoginGate(errorMessage = '') {
    stopPolling();
    state.authenticated = false;
    el('admin-dashboard').classList.add('hidden');
    el('login-gate').classList.remove('hidden');
    el('login-api-base').value = state.apiBase || window.location.origin;
    setBanner(el('login-error'), errorMessage ? 'error' : '', errorMessage);
  }

  function handleUnauthorized(reason) {
    state.token = '';
    state.rememberSession = false;
    clearSessionStorage();
    el('login-token').value = '';
    el('login-remember-session').checked = false;
    showLoginGate(reason);
  }

  function showDashboard() {
    state.authenticated = true;
    el('login-gate').classList.add('hidden');
    el('admin-dashboard').classList.remove('hidden');
    el('hdr-api-base').textContent = state.apiBase;
    setBanner(el('login-error'), '', '');
    showGlobalStatus('', '');
    updatePollingBadge();
    startPolling();
  }

  async function attemptLogin(apiBaseInput, tokenInput, remember) {
    const apiBase = normalizeBaseUrl(apiBaseInput);
    const token = String(tokenInput || '').trim();
    const prevBase = state.apiBase;
    const prevToken = state.token;

    state.apiBase = apiBase;
    state.token = token;
    state.rememberSession = Boolean(remember);

    setBanner(el('login-error'), 'info', 'Verifying control-plane access via GET /v1/admin/overview...');
    el('login-submit-btn').disabled = true;
    el('login-quick-connect-btn').disabled = true;

    try {
      const overview = await apiFetch('/v1/admin/overview');
      state.overview = overview;
      saveSessionIfRequested();
      showDashboard();
      renderOverview(overview);
      await loadAllInitialData();
    } catch (err) {
      state.apiBase = prevBase;
      state.token = prevToken;
      clearSessionStorage();
      setBanner(el('login-error'), 'error', `Sign-in failed: ${err.message}`);
    } finally {
      el('login-submit-btn').disabled = false;
      el('login-quick-connect-btn').disabled = false;
    }
  }

  function signOut() {
    stopPolling();
    state.token = '';
    state.rememberSession = false;
    state.authenticated = false;
    state.overview = null;
    state.jobs = [];
    state.storageProfiles = [];
    state.auditEvents = [];
    clearSessionStorage();
    el('login-token').value = '';
    el('login-remember-session').checked = false;
    showLoginGate('');
  }

  /* ==================== NAVIGATION & POLLING ==================== */

  function switchSection(sectionName) {
    const valid = ['overview', 'topology', 'storage', 'policy', 'manifests', 'audit', 'blueprints'];
    const next = valid.includes(sectionName) ? sectionName : 'overview';
    state.activeSection = next;

    document.querySelectorAll('.side-nav-btn').forEach((btn) => {
      const isMatch = btn.getAttribute('data-section') === next;
      btn.classList.toggle('active', isMatch);
    });

    valid.forEach((sec) => {
      const node = el(`section-${sec}`);
      if (node) node.classList.toggle('hidden', sec !== next);
    });

    if (next === 'topology') {
      refreshTopologyData().catch((err) => showGlobalStatus('error', err.message));
    } else if (next === 'storage') {
      refreshStorageSection().catch((err) => showGlobalStatus('error', err.message));
    } else if (next === 'policy') {
      loadRuntimePolicy().catch((err) => showGlobalStatus('error', err.message));
    } else if (next === 'manifests') {
      loadRevisions().catch((err) => showGlobalStatus('error', err.message));
      if (!el('manifest-yaml-editor').value.trim()) {
        loadActiveManifestYaml().catch(() => {});
      }
    } else if (next === 'audit') {
      loadAuditEvents().catch((err) => showGlobalStatus('error', err.message));
    } else if (next === 'blueprints') {
      syncBlueprintDefaultsFromState();
      if (!el('bp-output-code').textContent.trim()) {
        generateBlueprint().catch(() => {});
      }
    }
  }

  function updatePollingBadge() {
    const badge = el('hdr-poll-status');
    if (!badge) return;
    if (!state.pollEnabled) {
      badge.className = 'badge badge-neutral mono';
      badge.textContent = 'Manual';
    } else if (document.hidden) {
      badge.className = 'badge badge-warn mono';
      badge.textContent = 'Paused (tab hidden)';
    } else {
      badge.className = 'badge badge-ok mono';
      badge.textContent = 'Live 4s';
    }
  }

  function startPolling() {
    stopPolling();
    updatePollingBadge();
    if (!state.authenticated || !state.pollEnabled || document.hidden) {
      return;
    }
    state.pollTimerId = window.setInterval(() => {
      if (!state.authenticated || !state.pollEnabled || document.hidden || state.pollInFlight) {
        return;
      }
      pollOverviewAndJobs();
    }, POLL_INTERVAL_MS);
  }

  function stopPolling() {
    if (state.pollTimerId !== null) {
      window.clearInterval(state.pollTimerId);
      state.pollTimerId = null;
    }
  }

  async function pollOverviewAndJobs() {
    if (state.pollInFlight || !state.authenticated) return;
    state.pollInFlight = true;
    try {
      const [overview, jobs] = await Promise.all([
        apiFetch('/v1/admin/overview'),
        fetchJobsList(),
      ]);
      if (!state.authenticated) return;
      state.overview = overview;
      state.jobs = jobs;
      renderOverview(overview);
      renderJobsTable(jobs);
      if (state.activeSection === 'topology') {
        renderTopology();
      }
    } catch {
      // Transient polling errors are handled quietly unless 401 triggered logout.
    } finally {
      state.pollInFlight = false;
    }
  }

  async function loadAllInitialData() {
    await Promise.allSettled([
      fetchJobsList().then((jobs) => {
        state.jobs = jobs;
        renderJobsTable(jobs);
      }),
      refreshStorageSection(),
      loadRuntimePolicy(),
      loadRevisions(),
      loadActiveManifestYaml(),
      loadAuditEvents(),
    ]);
    renderTopology();
  }

  /* ==================== SECTION 1: OVERVIEW & JOBS ==================== */

  async function refreshOverviewNow() {
    const [overview, jobs] = await Promise.all([
      apiFetch('/v1/admin/overview'),
      fetchJobsList(),
    ]);
    state.overview = overview;
    state.jobs = jobs;
    renderOverview(overview);
    renderJobsTable(jobs);
    if (state.activeSection === 'topology') {
      renderTopology();
    }
  }

  async function fetchJobsList() {
    const status = el('jobs-status-filter').value;
    const limit = el('jobs-limit-select').value || '50';
    const params = new URLSearchParams();
    params.set('limit', limit);
    if (status) params.set('status', status);
    return apiFetch(`/v1/admin/jobs?${params.toString()}`);
  }

  function renderOverview(ov) {
    if (!ov) return;
    el('hdr-server-mode').textContent = `mode: ${ov.server_mode || '—'}`;
    el('hdr-db-backend').textContent = `db: ${ov.database_backend || '—'}`;
    el('hdr-default-storage').textContent = `storage: ${ov.active_default_storage || '—'}`;
    el('hdr-policy-version').textContent =
      ov.runtime_policy_version != null ? `policy: v${ov.runtime_policy_version}` : 'policy: static';

    const hdrStaging = el('hdr-staging-badge');
    const ovStaging = el('ov-staging-pressure-badge');
    if (ov.staging_pressure_active) {
      hdrStaging.className = 'badge badge-danger mono';
      hdrStaging.textContent = 'staging: PRESSURE';
      ovStaging.className = 'badge badge-danger';
      ovStaging.textContent = 'Staging Disk: PRESSURE ACTIVE';
    } else {
      hdrStaging.className = 'badge badge-ok mono';
      hdrStaging.textContent = 'staging: ok';
      ovStaging.className = 'badge badge-ok';
      ovStaging.textContent = 'Staging Disk: Healthy';
    }

    el('ov-generated-at').textContent = `Updated: ${formatTime(ov.generated_at)}`;
    const videos = ov.videos || {};
    el('ov-library-summary').textContent =
      `Videos: ${videos.total ?? 0} total (${videos.ready ?? 0} ready, ${videos.processing ?? 0} processing, ${videos.failed ?? 0} failed)`;

    const q = ov.queue || {};
    const uploads = ov.uploads || {};
    el('kpi-queued').textContent = String(q.queued ?? 0);
    el('kpi-running').textContent = String(q.running ?? 0);
    el('kpi-failed').textContent = String(q.failed ?? 0);
    el('kpi-completed').textContent = String(q.completed ?? 0);
    el('kpi-active-leases').textContent = String(q.active_leases ?? 0);
    el('kpi-oldest-queued').textContent = formatAgeSecs(q.oldest_queued_age_secs);
    el('kpi-expired-uploads').textContent = String(uploads.expired_uncleaned ?? 0);
    el('kpi-active-uploads').textContent = `Active sessions: ${uploads.active_sessions ?? 0}`;
    el('kpi-cancelled').textContent = String(q.cancelled ?? 0);
    el('kpi-videos-ready').textContent = `Library ready: ${videos.ready ?? 0}`;

    renderCostHints(ov.cost_hints || []);
  }

  function renderCostHints(hints) {
    el('cost-hints-count').textContent = String(hints.length);
    const list = el('cost-hints-list');
    if (!hints.length) {
      list.innerHTML =
        '<div class="alert alert-ok" style="margin-bottom:0">No active cost or capacity warnings.</div>';
      return;
    }
    list.innerHTML = hints
      .map((h) => {
        const sev = String(h.severity || 'info').toLowerCase();
        const badgeCls =
          sev === 'critical' ? 'badge-danger' : sev === 'warning' ? 'badge-warn' : 'badge-info';
        const profileTag = h.profile_id
          ? `<span class="badge badge-neutral mono">profile: ${escapeHtml(h.profile_id)}</span>`
          : '';
        return `
          <div class="hint-item">
            <div class="hint-item-head">
              <span class="badge ${badgeCls}">${escapeHtml(sev.toUpperCase())}</span>
              <span class="badge badge-neutral mono">${escapeHtml(h.code)}</span>
              ${profileTag}
            </div>
            <div class="hint-msg">${escapeHtml(h.message)}</div>
            <div class="hint-rec">Recommendation: ${escapeHtml(h.recommendation)}</div>
          </div>
        `;
      })
      .join('');
  }

  function statusBadgeClass(status) {
    switch (String(status || '').toLowerCase()) {
      case 'completed':
      case 'ready':
      case 'ok':
      case 'active':
        return 'badge-ok';
      case 'running':
      case 'processing':
      case 'queued':
        return 'badge-info';
      case 'failed':
      case 'error':
      case 'critical':
        return 'badge-danger';
      case 'cancelled':
      case 'warning':
      case 'superseded':
        return 'badge-warn';
      default:
        return 'badge-neutral';
    }
  }

  function renderJobsTable(jobs) {
    const tbody = el('jobs-table-body');
    const empty = el('jobs-empty-state');
    if (!jobs || !jobs.length) {
      tbody.innerHTML = '';
      empty.classList.remove('hidden');
      return;
    }
    empty.classList.add('hidden');
    tbody.innerHTML = jobs
      .map((job) => {
        const st = String(job.status || '').toLowerCase();
        const canRetry = st === 'failed' || st === 'cancelled';
        const canCancel = st === 'queued' || st === 'running';
        const workerText = job.claimed_by
          ? `${escapeHtml(job.claimed_by)}${job.lease_expires_at ? `<br><span class="muted">${escapeHtml(formatTime(job.lease_expires_at))}</span>` : ''}`
          : '<span class="muted">—</span>';
        const errText = job.last_error
          ? `<span class="mono" style="color:var(--danger)" title="${escapeHtml(job.last_error)}">${escapeHtml(job.last_error.slice(0, 120))}${job.last_error.length > 120 ? '…' : ''}</span>`
          : '<span class="muted">—</span>';
        const stageText = job.stage_detail ? ` · ${escapeHtml(job.stage_detail)}` : '';
        return `
          <tr>
            <td class="mono">${escapeHtml(job.job_id)}</td>
            <td class="mono">${escapeHtml(job.video_id)}</td>
            <td><span class="badge ${statusBadgeClass(st)}">${escapeHtml(st)}</span></td>
            <td class="mono">${escapeHtml(job.attempt)} / ${escapeHtml(job.max_attempts)}</td>
            <td class="mono">${escapeHtml(job.progress_pct)}%${stageText}</td>
            <td class="mono">${workerText}</td>
            <td>${errText}</td>
            <td class="mono muted">${escapeHtml(formatTime(job.updated_at))}</td>
            <td>
              <div class="profile-actions">
                <button type="button" class="btn btn-secondary btn-sm" data-job-action="retry" data-job-id="${escapeHtml(job.job_id)}" ${canRetry ? '' : 'disabled'}>Retry</button>
                <button type="button" class="btn btn-danger-ghost btn-sm" data-job-action="cancel" data-job-id="${escapeHtml(job.job_id)}" ${canCancel ? '' : 'disabled'}>Cancel</button>
              </div>
            </td>
          </tr>
        `;
      })
      .join('');
  }

  async function handleJobAction(action, jobId) {
    try {
      const endpoint =
        action === 'retry'
          ? `/v1/admin/jobs/${encodeURIComponent(jobId)}/retry`
          : `/v1/admin/jobs/${encodeURIComponent(jobId)}/cancel`;
      const updated = await apiFetch(endpoint, { method: 'POST' });
      showGlobalStatus('ok', `Job '${updated.job_id}' transitioned to '${updated.status}'.`);
      await refreshOverviewNow();
    } catch (err) {
      showGlobalStatus('error', `Failed to ${action} job '${jobId}': ${err.message}`);
    }
  }

  /* ==================== SECTION 2: SVG TOPOLOGY MAP ==================== */

  async function refreshTopologyData() {
    const [ov, pol, profiles, status] = await Promise.all([
      apiFetch('/v1/admin/overview'),
      apiFetch('/v1/admin/runtime-policy'),
      apiFetch('/v1/storage/profiles'),
      apiFetch('/v1/storage/status'),
    ]);
    state.overview = ov;
    state.runtimePolicy = pol;
    state.storageProfiles = profiles;
    state.storageStatus = status;
    renderOverview(ov);
    renderTopology();
  }

  function setTopologyNodeState(nodeId, badgeText, subText, detailText, level) {
    const node = el(nodeId);
    if (!node) return;
    const accent = node.querySelector('.topo-accent');
    const pill = node.querySelector('.topo-pill-bg');
    if (accent) {
      accent.setAttribute(
        'class',
        `topo-accent ${level === 'danger' ? 'topo-accent-danger' : level === 'warn' ? 'topo-accent-warn' : level === 'ok' ? 'topo-accent-ok' : 'topo-accent-info'}`
      );
    }
    if (pill) {
      pill.setAttribute(
        'class',
        `topo-pill-bg ${level === 'danger' ? 'topo-pill-danger' : level === 'warn' ? 'topo-pill-warn' : level === 'ok' ? 'topo-pill-ok' : ''}`
      );
    }
    const prefix = nodeId.replace('topo-node-', 'topo-');
    const subEl = el(`${prefix}-sub`);
    const detEl = el(`${prefix}-detail`);
    const badgeEl = el(`${prefix}-badge`);
    if (subEl) subEl.textContent = subText;
    if (detEl) detEl.textContent = detailText;
    if (badgeEl) badgeEl.textContent = badgeText;
  }

  function renderTopology() {
    const ov = state.overview || {};
    const pol = state.runtimePolicy || {};
    const auth = pol.auth || {};
    const dispatch = pol.dispatch || {};
    const q = ov.queue || {};
    const uploads = ov.uploads || {};
    const profiles = state.storageProfiles || [];

    const authMode = auth.mode || 'disabled';
    const authWarning = authMode === 'disabled';
    const authDetail =
      authMode === 'oidc'
        ? auth.jwks_uri || auth.issuer || 'jwks configured'
        : auth.issuer || `claim: ${auth.tenant_claim || 'tenant_id'}`;
    setTopologyNodeState(
      'topo-node-auth',
      authWarning ? 'WARN: disabled' : 'HEALTHY',
      `mode: ${authMode}`,
      authDetail.slice(0, 26),
      authWarning ? 'warn' : 'ok'
    );

    const apiMode = ov.server_mode || dispatch.topology || 'all';
    const expUploads = uploads.expired_uncleaned || 0;
    setTopologyNodeState(
      'topo-node-api',
      expUploads > 0 ? `WARN: ${expUploads} exp` : 'HEALTHY',
      `server: ${apiMode}`,
      `policy v${ov.runtime_policy_version ?? pol.version ?? 0} · up:${uploads.active_sessions ?? 0}`,
      expUploads > 0 ? 'warn' : 'ok'
    );

    const failedCount = q.failed || 0;
    setTopologyNodeState(
      'topo-node-queue',
      failedCount > 0 ? `WARN: ${failedCount} fail` : 'HEALTHY',
      `db: ${ov.database_backend || 'sqlite'}`,
      `q:${q.queued ?? 0} r:${q.running ?? 0} l:${q.active_leases ?? 0}`,
      failedCount > 0 ? 'warn' : 'ok'
    );

    const execName = dispatch.worker_executor || 'embedded';
    const stagingWarn = Boolean(ov.staging_pressure_active);
    setTopologyNodeState(
      'topo-node-compute',
      stagingWarn ? 'CRITICAL: disk' : 'HEALTHY',
      `exec: ${execName}`,
      `accel:${dispatch.accel || 'auto'} max:${dispatch.max_concurrent_jobs ?? 2}`,
      stagingWarn ? 'danger' : 'ok'
    );

    const enabledCount = profiles.filter((p) => p.enabled).length;
    const defaultTarget = ov.active_default_storage || (state.storageStatus && state.storageStatus.active_upload_target) || 'local';
    setTopologyNodeState(
      'topo-node-storage',
      enabledCount > 0 ? `${enabledCount} profile(s)` : 'LOCAL ONLY',
      `default: ${defaultTarget}`,
      `targets: ${state.storageStatus ? (state.storageStatus.available_targets || []).length : 1}`,
      'ok'
    );

    const grid = el('topology-summary-grid');
    const cards = [
      {
        title: 'Auth IdP / Ingress',
        section: 'policy',
        status: authWarning ? 'warn' : 'ok',
        lines: [
          `Auth Mode: ${authMode}`,
          `Issuer: ${auth.issuer || '—'}`,
          `Tenant Claim: ${auth.tenant_claim || 'tenant_id'}`,
        ],
      },
      {
        title: 'Control Plane API',
        section: 'overview',
        status: expUploads > 0 ? 'warn' : 'ok',
        lines: [
          `Server Mode: ${apiMode}`,
          `Runtime Policy: v${ov.runtime_policy_version ?? pol.version ?? 0}`,
          `Active / Expired Uploads: ${uploads.active_sessions ?? 0} / ${expUploads}`,
        ],
      },
      {
        title: 'Metadata & Queue',
        section: 'overview',
        status: failedCount > 0 ? 'warn' : 'ok',
        lines: [
          `Database: ${ov.database_backend || '—'}`,
          `Queued / Running / Failed: ${q.queued ?? 0} / ${q.running ?? 0} / ${failedCount}`,
          `Active Worker Leases: ${q.active_leases ?? 0}`,
        ],
      },
      {
        title: 'Compute Dispatch / Workers',
        section: 'policy',
        status: stagingWarn ? 'danger' : 'ok',
        lines: [
          `Executor: ${execName} (${dispatch.topology || 'embedded'})`,
          `Accel / Max Jobs: ${dispatch.accel || 'auto'} / ${dispatch.max_concurrent_jobs ?? 2}`,
          `Staging Pressure: ${stagingWarn ? 'ACTIVE' : 'Healthy'}`,
        ],
      },
      {
        title: 'Storage Backends',
        section: 'storage',
        status: 'ok',
        lines: [
          `Default Upload Target: ${defaultTarget}`,
          `DB Profiles: ${profiles.length} (${enabledCount} enabled)`,
          `Presigned Targets: ${(state.storageStatus && state.storageStatus.presigned_targets || []).join(', ') || 'none'}`,
        ],
      },
    ];

    grid.innerHTML = cards
      .map(
        (c) => `
        <div class="panel" style="margin-bottom:0">
          <div class="panel-head">
            <h3>${escapeHtml(c.title)}</h3>
            <span class="badge ${c.status === 'danger' ? 'badge-danger' : c.status === 'warn' ? 'badge-warn' : 'badge-ok'}">${escapeHtml(c.status.toUpperCase())}</span>
          </div>
          <div class="stack-col-sm muted" style="font-size:12.5px;margin-bottom:10px">
            ${c.lines.map((l) => `<div class="mono">${escapeHtml(l)}</div>`).join('')}
          </div>
          <button type="button" class="btn btn-secondary btn-sm" data-jump-section="${escapeHtml(c.section)}">Open Panel</button>
        </div>
      `
      )
      .join('');
  }

  /* ==================== SECTION 3: MULTI-CLOUD STORAGE & CORS ==================== */

  async function refreshStorageSection() {
    const [status, profiles] = await Promise.all([
      apiFetch('/v1/storage/status'),
      apiFetch('/v1/storage/profiles'),
    ]);
    state.storageStatus = status;
    state.storageProfiles = profiles;
    renderStorageSection();
  }

  function renderStorageSection() {
    const st = state.storageStatus || {};
    const profiles = state.storageProfiles || [];
    el('storage-default-backend').textContent = `primary: ${st.default_backend || 'local'}`;
    el('storage-active-target').textContent = `active upload: ${st.active_upload_target || 'local'}`;
    el('storage-presigned-targets').textContent =
      `presigned: ${(st.presigned_targets || []).join(', ') || 'none'}`;

    const originInput = el('playback-probe-origin');
    if (originInput && !originInput.value.trim()) {
      originInput.value = window.location.origin;
    }

    const listEl = el('storage-profiles-list');
    const cards = [];

    const hasLocal =
      st.default_backend === 'local' ||
      (Array.isArray(st.available_targets) && st.available_targets.includes('local'));
    const hasCustomLocalProfile = profiles.some((p) => p.id === 'local');

    if (hasLocal && !hasCustomLocalProfile) {
      const localIsDefault = st.active_upload_target === 'local';
      cards.push(`
        <div class="profile-card ${localIsDefault ? 'is-default' : ''}">
          <div class="profile-card-head">
            <div class="profile-card-title">
              <strong class="mono">local</strong>
              <span class="badge badge-neutral mono">localfs</span>
              ${localIsDefault ? '<span class="badge badge-info">DEFAULT UPLOAD</span>' : ''}
              <span class="badge badge-ok">BUILT-IN</span>
            </div>
          </div>
          <div class="profile-meta mono">
            <div>Backend: server local_root</div>
            <div>Delivery: API proxy (/streams/*)</div>
          </div>
          <div class="profile-actions">
            <button type="button" class="btn btn-secondary btn-sm" data-sp-action="set-default-local" ${localIsDefault ? 'disabled' : ''}>Set Default</button>
            <button type="button" class="btn btn-secondary btn-sm" data-sp-action="test" data-sp-id="local">Test CRUD</button>
            <button type="button" class="btn btn-secondary btn-sm" data-sp-action="verify-playback" data-sp-id="local">Verify Playback</button>
          </div>
        </div>
      `);
    }

    for (const p of profiles) {
      const isDef = Boolean(p.is_default_upload);
      cards.push(`
        <div class="profile-card ${isDef ? 'is-default' : ''}">
          <div class="profile-card-head">
            <div class="profile-card-title">
              <strong class="mono">${escapeHtml(p.id)}</strong>
              <span class="badge badge-info mono">${escapeHtml(p.provider)}</span>
              ${isDef ? '<span class="badge badge-info">DEFAULT UPLOAD</span>' : ''}
              <span class="badge ${p.enabled ? 'badge-ok' : 'badge-warn'}">${p.enabled ? 'ENABLED' : 'DISABLED'}</span>
              <span class="badge badge-neutral mono">v${escapeHtml(p.version)}</span>
            </div>
            <span class="mono muted">${p.tenant_id ? `tenant: ${escapeHtml(p.tenant_id)}` : 'global'}</span>
          </div>
          <div class="profile-meta mono">
            <div>Bucket: ${escapeHtml(p.bucket || '—')}</div>
            <div>Region: ${escapeHtml(p.region || '—')}</div>
            <div>Endpoint: ${escapeHtml(p.endpoint || '—')}</div>
            <div>Public URL: ${escapeHtml(p.public_base_url || '—')}</div>
            <div>Access Key: ${escapeHtml(p.access_key_id_masked || '—')}</div>
            <div>Delete Raw: ${p.delete_raw_after_ready ? 'true' : 'false'}</div>
            <div>Verified: ${escapeHtml(p.last_verified_at ? formatTime(p.last_verified_at) : 'never')}</div>
          </div>
          <div class="profile-actions">
            <button type="button" class="btn btn-secondary btn-sm" data-sp-action="edit" data-sp-id="${escapeHtml(p.id)}">Edit</button>
            <button type="button" class="btn btn-secondary btn-sm" data-sp-action="set-default" data-sp-id="${escapeHtml(p.id)}" ${isDef ? 'disabled' : ''}>Set Default</button>
            <button type="button" class="btn btn-secondary btn-sm" data-sp-action="test" data-sp-id="${escapeHtml(p.id)}">Test CRUD</button>
            <button type="button" class="btn btn-secondary btn-sm" data-sp-action="verify-playback" data-sp-id="${escapeHtml(p.id)}">Verify Playback</button>
            <button type="button" class="btn btn-danger-ghost btn-sm" data-sp-action="delete" data-sp-id="${escapeHtml(p.id)}">Delete</button>
          </div>
        </div>
      `);
    }

    if (!cards.length) {
      listEl.innerHTML = '<div class="empty-state">No storage profiles configured yet.</div>';
    } else {
      listEl.innerHTML = cards.join('');
    }
  }

  function updateStorageProviderFields() {
    const provider = el('sp-provider').value;
    const isLocal = provider === 'local';
    const isR2 = provider === 'r2';
    const isAz = provider === 'azblob';
    const isGcs = provider === 'gcs';

    el('sp-local-note').classList.toggle('hidden', !isLocal);
    el('sp-account-id-group').classList.toggle('hidden', !isR2);
    el('sp-bucket-group').classList.toggle('hidden', isLocal);
    el('sp-endpoint-group').classList.toggle('hidden', isLocal);
    el('sp-creds-group').classList.toggle('hidden', isLocal);
    el('sp-gcs-note').classList.toggle('hidden', !isGcs);

    if (isR2) {
      el('sp-bucket-label').textContent = 'R2 Bucket Name';
      el('sp-region-label').textContent = 'Region (default: auto)';
      el('sp-region').placeholder = 'auto';
      el('sp-endpoint-label').textContent = 'R2 S3 Endpoint URL (Optional if Account ID set)';
      el('sp-endpoint').placeholder = 'https://<account_id>.r2.cloudflarestorage.com';
      el('sp-access-key-label').textContent = 'Access Key ID';
      el('sp-secret-key-label').textContent = 'Secret Access Key';
    } else if (provider === 's3') {
      el('sp-bucket-label').textContent = 'S3 Bucket Name';
      el('sp-region-label').textContent = 'AWS Region';
      el('sp-region').placeholder = 'us-east-1';
      el('sp-endpoint-label').textContent = 'S3 Endpoint URL (Optional for AWS S3; required for MinIO/custom)';
      el('sp-endpoint').placeholder = 'https://s3.us-east-1.amazonaws.com';
      el('sp-access-key-label').textContent = 'AWS Access Key ID';
      el('sp-secret-key-label').textContent = 'AWS Secret Access Key';
    } else if (isAz) {
      el('sp-bucket-label').textContent = 'Azure Container Name';
      el('sp-region-label').textContent = 'Region (default: global)';
      el('sp-region').placeholder = 'global';
      el('sp-endpoint-label').textContent = 'Blob Endpoint URL (Optional if Account Name set)';
      el('sp-endpoint').placeholder = 'https://<account>.blob.core.windows.net';
      el('sp-access-key-label').textContent = 'Azure Storage Account Name';
      el('sp-secret-key-label').textContent = 'Azure Storage Account Key';
    } else if (isGcs) {
      el('sp-bucket-label').textContent = 'GCS Bucket Name';
      el('sp-region-label').textContent = 'Location / Region';
      el('sp-region').placeholder = 'auto';
      el('sp-endpoint-label').textContent = 'GCS Endpoint URL';
      el('sp-endpoint').placeholder = 'https://storage.googleapis.com';
      el('sp-access-key-label').textContent = 'Service Account Email / Label';
      el('sp-secret-key-label').textContent = 'Service Account JSON Credentials';
    }
  }

  function resetStorageForm() {
    state.editingProfileId = null;
    state.editingProfileVersion = null;
    el('sp-form-title').textContent = 'Create Storage Profile';
    el('sp-id').disabled = false;
    el('sp-id').value = '';
    el('sp-provider').value = 'r2';
    el('sp-tenant-id').value = '';
    el('sp-account-id').value = '';
    el('sp-bucket').value = '';
    el('sp-region').value = '';
    el('sp-endpoint').value = '';
    el('sp-access-key-id').value = '';
    el('sp-secret-access-key').value = '';
    el('sp-public-base-url').value = '';
    el('sp-is-default-upload').checked = false;
    el('sp-delete-raw').checked = false;
    el('sp-enabled').checked = true;
    setBanner(el('sp-form-feedback'), '', '');
    updateStorageProviderFields();
  }

  function loadProfileIntoForm(profileId) {
    const profile = state.storageProfiles.find((p) => p.id === profileId);
    if (!profile) return;
    state.editingProfileId = profile.id;
    state.editingProfileVersion = profile.version;
    el('sp-form-title').textContent = `Edit Storage Profile: ${profile.id} (v${profile.version})`;
    el('sp-id').value = profile.id;
    el('sp-id').disabled = true;
    el('sp-provider').value = profile.provider || 'r2';
    el('sp-tenant-id').value = profile.tenant_id || '';
    el('sp-account-id').value = '';
    el('sp-bucket').value = profile.bucket || '';
    el('sp-region').value = profile.region || '';
    el('sp-endpoint').value = profile.endpoint || '';
    el('sp-access-key-id').value = '';
    el('sp-secret-access-key').value = '';
    el('sp-public-base-url').value = profile.public_base_url || '';
    el('sp-is-default-upload').checked = Boolean(profile.is_default_upload);
    el('sp-delete-raw').checked = Boolean(profile.delete_raw_after_ready);
    el('sp-enabled').checked = Boolean(profile.enabled);
    setBanner(
      el('sp-form-feedback'),
      'info',
      `Editing '${profile.id}'. Leave Secret blank to preserve encrypted credentials (secret://profile/${profile.id}).`
    );
    updateStorageProviderFields();
  }

  async function saveStorageProfile(event) {
    event.preventDefault();
    const id = el('sp-id').value.trim().toLowerCase();
    const provider = el('sp-provider').value.trim().toLowerCase();
    const tenantId = el('sp-tenant-id').value.trim() || null;
    const accountId = el('sp-account-id').value.trim() || null;
    const bucket = el('sp-bucket').value.trim();
    const region = el('sp-region').value.trim();
    const endpoint = el('sp-endpoint').value.trim();
    const accessKeyId = el('sp-access-key-id').value.trim();
    const secretAccessKey = el('sp-secret-access-key').value.trim();
    const publicBaseUrl = el('sp-public-base-url').value.trim() || null;
    const isDefault = el('sp-is-default-upload').checked;
    const deleteRaw = el('sp-delete-raw').checked;
    const enabled = el('sp-enabled').checked;

    if (provider === 'local' || id === 'local') {
      try {
        if (isDefault) {
          await apiFetch('/v1/storage/target', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ target: 'local' }),
          });
          setBanner(el('sp-form-feedback'), 'ok', 'Activated LocalFS (local) as default upload target.');
        } else {
          setBanner(el('sp-form-feedback'), 'info', 'LocalFS is built-in. Check "Set as Default Upload Target" to switch active uploads to local.');
        }
        await refreshStorageSection();
        await refreshOverviewNow();
      } catch (err) {
        setBanner(el('sp-form-feedback'), 'error', err.message);
      }
      return;
    }

    if (!id) {
      setBanner(el('sp-form-feedback'), 'error', 'Profile ID is required.');
      return;
    }

    const isEditing = state.editingProfileId !== null && state.editingProfileId === id;

    try {
      if (isEditing && !secretAccessKey) {
        if (accessKeyId) {
          setBanner(
            el('sp-form-feedback'),
            'error',
            'Enter Secret Access Key as well when rotating Access Key ID, or leave both Access Key ID and Secret Access Key blank to preserve stored credentials.'
          );
          return;
        }
        // Secret Preservation Rule: modular StorageProfile with secret://profile/<id> via batch endpoint.
        const spec = {
          id,
          tenant_id: tenantId,
          provider,
          bucket: bucket || null,
          endpoint: endpoint || null,
          region: region || null,
          account_id: provider === 'r2' ? accountId : null,
          public_base_url: publicBaseUrl,
          delete_raw_after_ready: deleteRaw,
          is_default_upload: isDefault,
          enabled,
          secret_ref: `secret://profile/${id}`,
        };
        const payload = {
          api_version: 'streamstudio.io/v1alpha1',
          kind: 'StorageProfile',
          metadata: { name: id },
          spec,
        };
        const res = await apiFetch('/v1/admin/manifests/batch?dry_run=false', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        });
        setBanner(
          el('sp-form-feedback'),
          'ok',
          `Updated '${id}' without modifying encrypted credentials (${(res.diff_summary || []).join('; ')}).`
        );
      } else {
        if (!secretAccessKey || !accessKeyId) {
          setBanner(
            el('sp-form-feedback'),
            'error',
            'Access Key ID and Secret Access Key are required when creating a profile or rotating credentials.'
          );
          return;
        }
        const query =
          isEditing && state.editingProfileVersion != null
            ? `?expected_version=${encodeURIComponent(state.editingProfileVersion)}`
            : '';
        const saved = await apiFetch(`/v1/storage/profiles/${encodeURIComponent(id)}${query}`, {
          method: 'PUT',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            id,
            tenant_id: tenantId,
            provider,
            account_id: provider === 'r2' ? accountId : null,
            endpoint: endpoint || null,
            bucket,
            region: region || null,
            access_key_id: accessKeyId,
            secret_access_key: secretAccessKey,
            public_base_url: publicBaseUrl,
            delete_raw_after_ready: deleteRaw,
            is_default_upload: isDefault,
            enabled,
          }),
        });
        state.editingProfileId = saved.id;
        state.editingProfileVersion = saved.version;
        el('sp-secret-access-key').value = '';
        setBanner(el('sp-form-feedback'), 'ok', `Saved storage profile '${saved.id}' (v${saved.version}).`);
      }

      await refreshStorageSection();
      await refreshOverviewNow();
    } catch (err) {
      setBanner(el('sp-form-feedback'), 'error', `Save failed: ${err.message}`);
    }
  }

  async function testStorageFormConnection() {
    const id = el('sp-id').value.trim().toLowerCase() || 'probe';
    const provider = el('sp-provider').value.trim().toLowerCase();
    const secret = el('sp-secret-access-key').value.trim();
    const accessKeyId = el('sp-access-key-id').value.trim();

    if (provider === 'local') {
      await handleStorageProfileAction('test', 'local');
      return;
    }

    if (!secret && state.editingProfileId) {
      await handleStorageProfileAction('test', state.editingProfileId);
      return;
    }

    if (!secret || !accessKeyId) {
      setBanner(
        el('sp-form-feedback'),
        'error',
        'Enter Access Key ID and Secret Access Key to test unsaved form credentials (or click Test CRUD on a saved profile).'
      );
      return;
    }

    setBanner(el('sp-form-feedback'), 'info', 'Running Put/Get/Delete connection probe...');
    try {
      const res = await apiFetch('/v1/storage/profiles/test', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          id,
          tenant_id: el('sp-tenant-id').value.trim() || null,
          provider,
          account_id: provider === 'r2' ? el('sp-account-id').value.trim() || null : null,
          endpoint: el('sp-endpoint').value.trim() || null,
          bucket: el('sp-bucket').value.trim(),
          region: el('sp-region').value.trim() || null,
          access_key_id: accessKeyId,
          secret_access_key: secret,
          public_base_url: el('sp-public-base-url').value.trim() || null,
        }),
      });
      setBanner(el('sp-form-feedback'), 'ok', res.message || `Verified in ${res.latency_ms} ms`);
    } catch (err) {
      setBanner(el('sp-form-feedback'), 'error', `Connection test failed: ${err.message}`);
    }
  }

  async function handleStorageProfileAction(action, profileId) {
    if (action === 'edit') {
      loadProfileIntoForm(profileId);
      return;
    }
    if (action === 'set-default-local') {
      try {
        await apiFetch('/v1/storage/target', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ target: 'local' }),
        });
        showGlobalStatus('ok', "Default upload target switched to 'local'.");
        await refreshStorageSection();
        await refreshOverviewNow();
      } catch (err) {
        showGlobalStatus('error', err.message);
      }
      return;
    }
    if (action === 'set-default') {
      try {
        const updated = await apiFetch(
          `/v1/storage/profiles/${encodeURIComponent(profileId)}/default`,
          { method: 'POST' }
        );
        showGlobalStatus('ok', `Storage profile '${updated.id}' is now the default upload target.`);
        await refreshStorageSection();
        await refreshOverviewNow();
      } catch (err) {
        showGlobalStatus('error', err.message);
      }
      return;
    }
    if (action === 'test') {
      setBanner(el('sp-form-feedback'), 'info', `Testing saved profile '${profileId}'...`);
      try {
        const res = await apiFetch(
          `/v1/storage/profiles/${encodeURIComponent(profileId)}/test`,
          { method: 'POST' }
        );
        setBanner(el('sp-form-feedback'), 'ok', res.message || `Verified '${profileId}' in ${res.latency_ms} ms.`);
        await refreshStorageSection();
      } catch (err) {
        setBanner(el('sp-form-feedback'), 'error', `Test CRUD failed for '${profileId}': ${err.message}`);
      }
      return;
    }
    if (action === 'verify-playback') {
      await verifyProfilePlayback(profileId);
      return;
    }
    if (action === 'delete') {
      openConfirmModal(
        `Delete Storage Profile '${profileId}'?`,
        `This deletes storage profile '${profileId}' from the control plane. Profiles referenced by active videos cannot be deleted until videos are removed.`,
        async () => {
          try {
            await apiFetch(`/v1/storage/profiles/${encodeURIComponent(profileId)}`, {
              method: 'DELETE',
            });
            if (state.editingProfileId === profileId) {
              resetStorageForm();
            }
            showGlobalStatus('ok', `Deleted storage profile '${profileId}'.`);
            await refreshStorageSection();
            await refreshOverviewNow();
          } catch (err) {
            showGlobalStatus('error', `Delete failed for '${profileId}': ${err.message}`);
          }
        }
      );
    }
  }

  async function verifyProfilePlayback(profileId) {
    const origin = (el('playback-probe-origin').value || '').trim() || window.location.origin;
    const resultEl = el('playback-probe-result');
    const corsWrap = el('playback-cors-json-wrap');
    const corsPre = el('playback-cors-json');
    const proxyNote = el('playback-proxy-fallback-note');

    resultEl.className = 'probe-result';
    resultEl.innerHTML = `<span class="badge badge-info">Probing ${escapeHtml(profileId)} for origin ${escapeHtml(origin)}…</span>`;
    corsWrap.classList.add('hidden');
    proxyNote.classList.add('hidden');

    try {
      const report = await apiFetch(
        `/v1/storage/profiles/${encodeURIComponent(profileId)}/verify-playback`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ origin }),
        }
      );

      const statusBadge = report.ok
        ? '<span class="badge badge-ok">PLAYBACK &amp; CORS OK</span>'
        : '<span class="badge badge-danger">PLAYBACK / CORS FAILED</span>';

      const rows = [
        `<div style="margin-bottom:8px">${statusBadge} <span class="badge badge-neutral mono">profile: ${escapeHtml(report.profile_id)}</span> <span class="badge badge-info mono">delivery: ${escapeHtml(report.delivery_mode)}</span></div>`,
        `<div class="profile-meta mono">
          <div>Presign OK: ${report.presign_ok ? 'true' : 'false'}</div>
          <div>OPTIONS status: ${escapeHtml(report.options_status ?? '—')}</div>
          <div>Range GET status: ${escapeHtml(report.range_status ?? '—')}</div>
          <div>Allow-Origin: ${escapeHtml(report.cors_allow_origin || 'missing')}</div>
          <div>Expose-Headers: ${escapeHtml(report.cors_expose_headers || 'missing')}</div>
        </div>`,
      ];

      if (report.remediation) {
        rows.push(
          `<div class="alert ${report.ok ? 'alert-info' : 'alert-warn'}" style="margin-top:10px;margin-bottom:0"><strong>Diagnostic:</strong> ${escapeHtml(report.remediation)}</div>`
        );
      }

      resultEl.innerHTML = rows.join('');

      if (!report.ok) {
        if (report.suggested_cors_json) {
          corsPre.textContent = JSON.stringify(report.suggested_cors_json, null, 2);
          corsWrap.classList.remove('hidden');
        }
        proxyNote.classList.remove('hidden');
      }
    } catch (err) {
      resultEl.innerHTML = `<div class="alert alert-error">Playback probe error: ${escapeHtml(err.message)}</div>`;
    }
  }

  /* ==================== SECTION 4: DISPATCH, AUTH & MEDIA POLICY ==================== */

  async function loadRuntimePolicy() {
    const policy = await apiFetch('/v1/admin/runtime-policy');
    state.runtimePolicy = policy;
    renderRuntimePolicyForm(policy);
    return policy;
  }

  function normalizeEncryptionModeForManifest(raw) {
    const norm = String(raw || 'none').trim().toLowerCase();
    if (norm === 'aes-128' || norm === 'aes128') return 'aes128';
    if (norm === 'cenc_clear_key') return 'cenc_clear_key';
    return 'none';
  }

  function normalizeTopologyForForm(raw) {
    const norm = String(raw || '').trim().toLowerCase();
    if (norm === 'ecs' || norm === 'eks' || norm === 'remote_worker') {
      return norm;
    }
    // Initial runtime server modes ('all', 'api', 'worker', 'worker-once') or unknown values map cleanly to 'embedded'.
    return 'embedded';
  }

  function renderRuntimePolicyForm(policy) {
    if (!policy) return;
    el('policy-version-badge').textContent = `v${policy.version ?? 0}`;
    el('policy-updated-at').textContent =
      policy.updated_at && policy.updated_at !== '1970-01-01T00:00:00Z'
        ? `Updated: ${formatTime(policy.updated_at)}`
        : 'Updated: startup defaults';

    const d = policy.dispatch || {};
    el('pol-topology').value = normalizeTopologyForForm(d.topology);
    el('pol-worker-executor').value = d.worker_executor || 'embedded';
    el('pol-accel').value = d.accel || 'auto';
    el('pol-max-concurrent-jobs').value = d.max_concurrent_jobs ?? 2;
    el('pol-min-free-staging-gb').value = d.min_free_staging_gb ?? 1;
    el('pol-k8s-namespace').value = d.k8s_namespace || '';
    el('pol-k8s-api-endpoint').value = d.k8s_api_endpoint || '';
    el('pol-worker-image').value = d.worker_image || '';
    el('pol-ecs-cluster').value = d.ecs_cluster || '';
    el('pol-ecs-task-definition').value = d.ecs_task_definition || '';
    el('pol-webhook-url').value = d.webhook_url || '';

    const a = policy.auth || {};
    el('pol-auth-mode').value = a.mode || 'disabled';
    el('pol-auth-issuer').value = a.issuer || '';
    el('pol-auth-jwks-uri').value = a.jwks_uri || '';
    el('pol-auth-audience').value = a.audience || '';
    el('pol-auth-tenant-claim').value = a.tenant_claim || 'tenant_id';

    const m = policy.media || {};
    const profiles = Array.isArray(m.profiles) && m.profiles.length ? m.profiles : ['360p', '480p', '720p', '1080p'];
    el('pol-media-profiles-csv').value = profiles.join(', ');
    syncProfileCheckboxesFromCsv();
    el('pol-remux-if-compatible').checked = Boolean(m.remux_if_compatible);
    el('pol-encryption-mode').value = normalizeEncryptionModeForManifest(m.encryption_mode);

    updateDispatchExecutorVisibility();
  }

  function updateDispatchExecutorVisibility() {
    const exec = el('pol-worker-executor').value;
    el('pol-k8s-fields').classList.toggle('hidden', exec !== 'kubernetes_job');
    el('pol-ecs-fields').classList.toggle('hidden', exec !== 'ecs_task');
    el('pol-webhook-fields').classList.toggle('hidden', exec !== 'external_webhook');
  }

  function parseCsvProfiles(csv) {
    return String(csv || '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean);
  }

  function syncProfileCheckboxesFromCsv() {
    const selected = new Set(parseCsvProfiles(el('pol-media-profiles-csv').value));
    el('pol-media-profile-checks')
      .querySelectorAll('input[type="checkbox"]')
      .forEach((cb) => {
        cb.checked = selected.has(cb.value);
      });
  }

  function syncCsvFromProfileCheckboxes() {
    const existing = parseCsvProfiles(el('pol-media-profiles-csv').value);
    const standard = new Set();
    const checkedStandard = [];
    el('pol-media-profile-checks')
      .querySelectorAll('input[type="checkbox"]')
      .forEach((cb) => {
        standard.add(cb.value);
        if (cb.checked) checkedStandard.push(cb.value);
      });
    const custom = existing.filter((p) => !standard.has(p));
    el('pol-media-profiles-csv').value = [...checkedStandard, ...custom].join(', ');
  }

  function buildPolicyBatchPayload() {
    const maxJobs = Math.max(1, parseInt(el('pol-max-concurrent-jobs').value, 10) || 2);
    const minStagingGb = Math.max(0, parseInt(el('pol-min-free-staging-gb').value, 10) || 0);
    const profiles = parseCsvProfiles(el('pol-media-profiles-csv').value);

    const dispatchSpec = {
      topology: el('pol-topology').value.trim() || 'embedded',
      worker_executor: el('pol-worker-executor').value.trim() || 'embedded',
      accel: el('pol-accel').value.trim() || 'auto',
      max_concurrent_jobs: maxJobs,
      min_free_staging_gb: minStagingGb,
      k8s_namespace: el('pol-k8s-namespace').value.trim() || null,
      k8s_api_endpoint: el('pol-k8s-api-endpoint').value.trim() || null,
      worker_image: el('pol-worker-image').value.trim() || null,
      ecs_cluster: el('pol-ecs-cluster').value.trim() || null,
      ecs_task_definition: el('pol-ecs-task-definition').value.trim() || null,
      webhook_url: el('pol-webhook-url').value.trim() || null,
    };

    const runtimeSpec = {
      auth_idp: {
        mode: el('pol-auth-mode').value.trim() || 'disabled',
        issuer: el('pol-auth-issuer').value.trim() || null,
        jwks_uri: el('pol-auth-jwks-uri').value.trim() || null,
        audience: el('pol-auth-audience').value.trim() || null,
        tenant_claim: el('pol-auth-tenant-claim').value.trim() || null,
      },
      media_defaults: {
        profiles: profiles.length ? profiles : ['720p'],
        remux_if_compatible: el('pol-remux-if-compatible').checked,
        encryption_mode: normalizeEncryptionModeForManifest(el('pol-encryption-mode').value),
      },
    };

    return [
      {
        api_version: 'streamstudio.io/v1alpha1',
        kind: 'DispatchPolicy',
        metadata: { name: 'runtime-dispatch' },
        spec: dispatchSpec,
      },
      {
        api_version: 'streamstudio.io/v1alpha1',
        kind: 'RuntimePolicy',
        metadata: { name: 'runtime-policy' },
        spec: runtimeSpec,
      },
    ];
  }

  async function submitPolicyBatch(dryRun) {
    const payload = buildPolicyBatchPayload();
    const previewCard = el('pol-preview-card');
    const diffBox = el('pol-diff-list');
    const warnBox = el('pol-warnings-list');
    const yamlPre = el('pol-yaml-preview');

    try {
      const res = await apiFetch(`/v1/admin/manifests/batch?dry_run=${dryRun ? 'true' : 'false'}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });

      previewCard.classList.remove('hidden');
      renderDiffItems(diffBox, res.diff_summary || []);
      renderWarningsBox(warnBox, res.warnings || []);
      yamlPre.textContent = res.redacted_yaml || '';

      if (!dryRun) {
        if (res.runtime_policy) {
          state.runtimePolicy = res.runtime_policy;
          renderRuntimePolicyForm(res.runtime_policy);
        } else {
          await loadRuntimePolicy();
        }
        await refreshOverviewNow();
        showGlobalStatus('ok', `Applied DispatchPolicy + RuntimePolicy (v${state.runtimePolicy ? state.runtimePolicy.version : '?'}).`);
      } else {
        showGlobalStatus('info', 'Dry-run diff generated for DispatchPolicy + RuntimePolicy.');
      }
    } catch (err) {
      showGlobalStatus('error', `Policy ${dryRun ? 'dry-run' : 'apply'} failed: ${err.message}`);
    }
  }

  /* ==================== SECTION 5: MANIFESTS, DIFF & ROLLBACK ==================== */

  async function loadActiveManifestYaml() {
    const yaml = await apiFetch('/v1/admin/manifest', {
      expectText: true,
      headers: { Accept: 'application/yaml' },
    });
    state.activeManifestYaml = yaml || '';
    el('manifest-yaml-editor').value = state.activeManifestYaml;
    return yaml;
  }

  async function loadRevisions() {
    const revisions = await apiFetch('/v1/admin/manifest/revisions');
    state.revisions = revisions || [];
    renderRevisionsTable(state.revisions);
    return revisions;
  }

  function renderRevisionsTable(revisions) {
    const tbody = el('man-revisions-body');
    const empty = el('man-revisions-empty');
    if (!revisions || !revisions.length) {
      tbody.innerHTML = '';
      empty.classList.remove('hidden');
      return;
    }
    empty.classList.add('hidden');
    tbody.innerHTML = revisions
      .map((rev) => {
        const isActive = String(rev.status || '').toLowerCase() === 'active';
        return `
          <tr>
            <td class="mono"><strong>v${escapeHtml(rev.version)}</strong></td>
            <td><span class="badge ${statusBadgeClass(rev.status)}">${escapeHtml(rev.status)}</span></td>
            <td class="mono" title="${escapeHtml(rev.checksum_sha256)}">${escapeHtml((rev.checksum_sha256 || '').slice(0, 16))}…</td>
            <td class="mono">${escapeHtml(rev.applied_by || '—')}</td>
            <td class="mono muted">${escapeHtml(formatTime(rev.applied_at))}</td>
            <td>
              <button type="button" class="btn btn-secondary btn-sm" data-rollback-version="${escapeHtml(rev.version)}" ${isActive ? 'disabled' : ''}>
                ${isActive ? 'Active' : 'Preview Rollback'}
              </button>
            </td>
          </tr>
        `;
      })
      .join('');
  }

  function renderDiffItems(container, summaryLines, lineDiff = []) {
    const htmlParts = [];
    for (const item of summaryLines || []) {
      const text = String(item);
      let cls = 'diff-mod';
      let prefix = '~ ';
      if (text.startsWith('+')) {
        cls = 'diff-add';
        prefix = '';
      } else if (text.startsWith('-')) {
        cls = 'diff-del';
        prefix = '';
      } else if (text.includes('no effective configuration changes')) {
        cls = 'diff-ctx';
        prefix = '  ';
      }
      htmlParts.push(`<div class="diff-line ${cls}">${escapeHtml(prefix + text)}</div>`);
    }

    for (const line of lineDiff) {
      htmlParts.push(
        `<div class="diff-line ${line.type === 'add' ? 'diff-add' : line.type === 'del' ? 'diff-del' : 'diff-ctx'}">${escapeHtml(line.text)}</div>`
      );
    }

    if (!htmlParts.length) {
      container.innerHTML = '<div class="diff-line diff-ctx">No changes detected.</div>';
    } else {
      container.innerHTML = htmlParts.join('');
    }
  }

  function computeLineDiff(beforeText, afterText) {
    if (!beforeText || !afterText || beforeText.trim() === afterText.trim()) return [];
    const aLines = beforeText.split('\n');
    const bLines = afterText.split('\n');
    const aSet = new Set(aLines);
    const bSet = new Set(bLines);
    const out = [];
    for (const line of aLines) {
      if (line.trim() && !bSet.has(line)) {
        out.push({ type: 'del', text: `- ${line}` });
      }
    }
    for (const line of bLines) {
      if (line.trim() && !aSet.has(line)) {
        out.push({ type: 'add', text: `+ ${line}` });
      }
    }
    return out.slice(0, 120);
  }

  function renderWarningsBox(container, warnings) {
    if (!warnings || !warnings.length) {
      container.classList.add('hidden');
      container.innerHTML = '';
      return;
    }
    container.classList.remove('hidden');
    container.innerHTML = `<strong>Warnings:</strong><ul style="margin:6px 0 0;padding-left:18px">${warnings
      .map((w) => `<li>${escapeHtml(w)}</li>`)
      .join('')}</ul>`;
  }

  async function runManifestBatch(dryRun) {
    const rawBody = el('manifest-yaml-editor').value;
    if (!rawBody.trim()) {
      showGlobalStatus('error', 'Manifest editor is empty.');
      return;
    }

    const prune = el('man-prune-check').checked;
    const forcePrune = el('man-force-prune-check').checked;
    const params = new URLSearchParams();
    params.set('dry_run', dryRun ? 'true' : 'false');
    if (prune) params.set('prune', 'true');
    if (forcePrune) params.set('force_prune', 'true');

    const statusBadge = el('man-diff-status');
    statusBadge.className = 'badge badge-info';
    statusBadge.textContent = dryRun ? 'Validating…' : 'Applying…';

    try {
      const res = await apiFetch(`/v1/admin/manifests/batch?${params.toString()}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/yaml' },
        body: rawBody,
      });

      statusBadge.className = 'badge badge-ok';
      statusBadge.textContent = dryRun
        ? `Dry-Run Valid (${res.applied_resources} resource${res.applied_resources === 1 ? '' : 's'})`
        : `Applied (${res.applied_resources} resource${res.applied_resources === 1 ? '' : 's'})`;

      renderWarningsBox(el('man-warnings-list'), res.warnings || []);
      const lineDiff = computeLineDiff(state.activeManifestYaml, res.redacted_yaml || '');
      renderDiffItems(el('man-diff-lines'), res.diff_summary || [], lineDiff);
      el('man-redacted-preview').textContent = res.redacted_yaml || '';

      if (!dryRun) {
        state.activeManifestYaml = res.redacted_yaml || rawBody;
        showGlobalStatus(
          'ok',
          `Applied ${res.applied_resources} resource(s).${res.revision ? ` New revision v${res.revision.version}.` : ''}`
        );
        await Promise.allSettled([
          loadRevisions(),
          refreshStorageSection(),
          loadRuntimePolicy(),
          refreshOverviewNow(),
        ]);
      }
    } catch (err) {
      statusBadge.className = 'badge badge-danger';
      statusBadge.textContent = 'Validation / Apply Error';
      renderWarningsBox(el('man-warnings-list'), []);
      el('man-diff-lines').innerHTML = `<div class="diff-line diff-del">${escapeHtml(err.message)}</div>`;
      showGlobalStatus('error', err.message);
    }
  }

  function openRollbackPreview(versionStr) {
    const version = Number(versionStr);
    const rev = state.revisions.find((r) => Number(r.version) === version);
    if (!rev) return;
    state.pendingRollbackVersion = version;
    el('man-rollback-target-label').textContent = `Preview Rollback -> v${version}`;
    el('man-rollback-details').innerHTML = `
      <div class="profile-meta mono">
        <div>Target Revision: <strong>v${escapeHtml(rev.version)}</strong></div>
        <div>Status: ${escapeHtml(rev.status)}</div>
        <div>Checksum: ${escapeHtml(rev.checksum_sha256)}</div>
        <div>Applied By: ${escapeHtml(rev.applied_by || '—')}</div>
        <div>Applied At: ${escapeHtml(formatTime(rev.applied_at))}</div>
      </div>
      <p class="muted" style="margin-top:8px;margin-bottom:0">
        Rolling back promotes revision v${escapeHtml(rev.version)} into a new active immutable revision, reconciles storage profiles (preserving secrets), and broadcasts the restored runtime policy.
      </p>
    `;
    el('man-rollback-preview').classList.remove('hidden');
  }

  async function confirmRollback() {
    const version = state.pendingRollbackVersion;
    if (version == null) return;
    try {
      const res = await apiFetch(`/v1/admin/manifest/rollback/${encodeURIComponent(version)}`, {
        method: 'POST',
      });
      el('man-rollback-preview').classList.add('hidden');
      state.pendingRollbackVersion = null;
      state.activeManifestYaml = res.redacted_yaml || '';
      el('manifest-yaml-editor').value = state.activeManifestYaml;
      el('man-diff-status').className = 'badge badge-ok';
      el('man-diff-status').textContent = `Rolled back to v${version} -> v${res.revision.version}`;
      renderDiffItems(el('man-diff-lines'), res.diff_summary || []);
      el('man-redacted-preview').textContent = state.activeManifestYaml;
      showGlobalStatus('ok', `Rolled back to v${version}. Active revision is now v${res.revision.version}.`);
      await Promise.allSettled([
        loadRevisions(),
        refreshStorageSection(),
        loadRuntimePolicy(),
        refreshOverviewNow(),
      ]);
    } catch (err) {
      showGlobalStatus('error', `Rollback to v${version} failed: ${err.message}`);
    }
  }

  /* ==================== SECTION 6: SECURITY AUDIT TRAIL ==================== */

  async function loadAuditEvents() {
    const limit = el('audit-limit-select').value || '100';
    const events = await apiFetch(`/v1/audit/events?limit=${encodeURIComponent(limit)}`);
    state.auditEvents = events || [];
    populateAuditFilterOptions(state.auditEvents);
    renderAuditTable();
  }

  function populateAuditFilterOptions(events) {
    const actionSelect = el('audit-action-filter');
    const roleSelect = el('audit-role-filter');
    const prevAction = actionSelect.value;
    const prevRole = roleSelect.value;

    const actions = Array.from(new Set(events.map((e) => e.action).filter(Boolean))).sort();
    const roles = Array.from(new Set(events.map((e) => e.actor_role).filter(Boolean))).sort();

    actionSelect.innerHTML =
      '<option value="">All actions</option>' +
      actions.map((a) => `<option value="${escapeHtml(a)}">${escapeHtml(a)}</option>`).join('');
    roleSelect.innerHTML =
      '<option value="">All actor roles</option>' +
      roles.map((r) => `<option value="${escapeHtml(r)}">${escapeHtml(r)}</option>`).join('');

    actionSelect.value = actions.includes(prevAction) ? prevAction : '';
    roleSelect.value = roles.includes(prevRole) ? prevRole : '';
  }

  function renderAuditTable() {
    const search = el('audit-search-input').value.trim().toLowerCase();
    const actionFilter = el('audit-action-filter').value;
    const roleFilter = el('audit-role-filter').value;
    const outcomeFilter = el('audit-outcome-filter').value;

    const filtered = state.auditEvents.filter((ev) => {
      if (actionFilter && ev.action !== actionFilter) return false;
      if (roleFilter && ev.actor_role !== roleFilter) return false;
      if (outcomeFilter && String(ev.outcome || '').toLowerCase() !== outcomeFilter) return false;
      if (search) {
        const hay = [
          ev.action,
          ev.actor_subject,
          ev.actor_role,
          ev.tenant_id,
          ev.target_type,
          ev.target_id,
          ev.outcome,
          ev.source_ip,
          ev.metadata_json,
        ]
          .filter(Boolean)
          .join(' ')
          .toLowerCase();
        if (!hay.includes(search)) return false;
      }
      return true;
    });

    el('audit-count-label').textContent = `${filtered.length} event${filtered.length === 1 ? '' : 's'}`;
    const tbody = el('audit-table-body');
    const empty = el('audit-empty-state');

    if (!filtered.length) {
      tbody.innerHTML = '';
      empty.classList.remove('hidden');
      return;
    }

    empty.classList.add('hidden');
    tbody.innerHTML = filtered
      .map((ev) => {
        const actor = [
          ev.actor_role ? `<span class="badge badge-neutral mono">${escapeHtml(ev.actor_role)}</span>` : '',
          ev.actor_subject ? `<div class="mono">${escapeHtml(ev.actor_subject)}</div>` : '',
          ev.tenant_id ? `<div class="mono muted">tenant: ${escapeHtml(ev.tenant_id)}</div>` : '',
        ]
          .filter(Boolean)
          .join('');
        const target = `${escapeHtml(ev.target_type)}${ev.target_id ? ` / ${escapeHtml(ev.target_id)}` : ''}`;
        const metaRaw = ev.metadata_json || '';
        const metaDisplay =
          metaRaw.length > 140
            ? `<details><summary class="mono">${escapeHtml(metaRaw.slice(0, 90))}…</summary><pre class="code-block mono" style="margin-top:6px">${escapeHtml(metaRaw)}</pre></details>`
            : `<span class="mono muted">${escapeHtml(metaRaw || '—')}</span>`;
        return `
          <tr>
            <td class="mono muted">${escapeHtml(formatTime(ev.occurred_at))}</td>
            <td class="mono"><strong>${escapeHtml(ev.action)}</strong></td>
            <td>${actor || '—'}</td>
            <td class="mono">${target}</td>
            <td><span class="badge ${statusBadgeClass(ev.outcome)}">${escapeHtml(ev.outcome)}</span></td>
            <td class="mono muted">${escapeHtml(ev.source_ip || '—')}</td>
            <td>${metaDisplay}</td>
          </tr>
        `;
      })
      .join('');
  }

  /* ==================== SECTION 7: SETUP ASSISTANT / BLUEPRINTS ==================== */

  function syncBlueprintDefaultsFromState() {
    if (state.overview && state.overview.database_backend) {
      const db = state.overview.database_backend.toLowerCase();
      if (db === 'postgres' || db === 'sqlite') {
        el('bp-db').value = db;
      }
    }
    updateStreamctlCliPreview();
  }

  function updateStreamctlCliPreview() {
    const target = el('bp-target').value;
    const db = el('bp-db').value;
    const topology = el('bp-topology').value;
    const workerMode = el('bp-worker-mode').value;
    const filename =
      (state.lastBlueprint && state.lastBlueprint.filename) ||
      (target === 'env'
        ? '.env.stream'
        : target === 'docker-compose'
          ? 'docker-compose.yml'
          : target === 'k8s-scaledjob'
            ? 'stream-k8s-scaledjob.yaml'
            : target === 'ecs-fargate'
              ? 'ecs-fargate-task-definitions.json'
              : 'stream-systemd.service');

    const lines = [
      `# 1. Authenticate streamctl against this control plane (never puts token in shell history)`,
      `streamctl --server "${state.apiBase}" login --token-stdin`,
      ``,
      `# 2. Inspect live overview & export declarative manifest`,
      `streamctl get overview`,
      `streamctl get manifest -o yaml > platform.yaml`,
      ``,
      `# 3. Preview & apply declarative updates`,
      `streamctl diff -f platform.yaml`,
      `streamctl apply -f platform.yaml`,
      ``,
      `# 4. Generate matching deployment blueprint`,
      `streamctl blueprint ${target} --db ${db} --topology ${topology} --worker-mode ${workerMode} --out ${filename}`,
    ];
    el('bp-cli-commands').textContent = lines.join('\n');
  }

  async function generateBlueprint() {
    const target = el('bp-target').value;
    const db = el('bp-db').value;
    const topology = el('bp-topology').value;
    const workerMode = el('bp-worker-mode').value;
    const apiImage = el('bp-api-image').value.trim();
    const workerImage = el('bp-worker-image').value.trim();

    const params = new URLSearchParams();
    params.set('db', db);
    params.set('topology', topology);
    params.set('worker_mode', workerMode);
    if (apiImage) params.set('api_image', apiImage);
    if (workerImage) params.set('worker_image', workerImage);

    try {
      const resp = await apiFetch(
        `/v1/admin/blueprints/${encodeURIComponent(target)}?${params.toString()}`
      );
      state.lastBlueprint = resp;
      el('bp-meta-bar').textContent =
        `File: ${resp.filename} | Type: ${resp.content_type} | Active Storage: ${resp.active_storage_target} | Profiles: ${(resp.storage_profile_ids || []).join(', ') || 'none'}`;
      el('bp-output-code').textContent = resp.content || '';

      const instList = el('bp-instructions-list');
      instList.innerHTML = (resp.instructions || [])
        .map((inst) => `<li>${escapeHtml(inst)}</li>`)
        .join('');

      updateStreamctlCliPreview();
    } catch (err) {
      showGlobalStatus('error', `Failed to generate blueprint: ${err.message}`);
    }
  }

  function downloadLastBlueprint() {
    if (!state.lastBlueprint || !state.lastBlueprint.content) {
      showGlobalStatus('warn', 'Generate a blueprint first before downloading.');
      return;
    }
    const blob = new Blob([state.lastBlueprint.content], {
      type: state.lastBlueprint.content_type || 'text/plain;charset=utf-8',
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = state.lastBlueprint.filename || 'blueprint.txt';
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  async function copyTextToClipboard(text, label) {
    if (!text) return;
    try {
      await navigator.clipboard.writeText(text);
      showGlobalStatus('ok', `Copied ${label} to clipboard.`);
    } catch {
      showGlobalStatus('warn', `Clipboard copy unavailable in this browser context.`);
    }
  }

  /* ==================== CONFIRMATION MODAL ==================== */

  function openConfirmModal(title, body, onConfirm) {
    state.confirmCallback = onConfirm;
    el('confirm-modal-title').textContent = title;
    el('confirm-modal-body').textContent = body;
    el('confirm-modal').classList.remove('hidden');
  }

  function closeConfirmModal() {
    state.confirmCallback = null;
    el('confirm-modal').classList.add('hidden');
  }

  /* ==================== EVENT WIRING & BOOT ==================== */

  function bindEvents() {
    // Login Gate
    el('login-form').addEventListener('submit', (e) => {
      e.preventDefault();
      attemptLogin(
        el('login-api-base').value,
        el('login-token').value,
        el('login-remember-session').checked
      );
    });

    el('login-quick-connect-btn').addEventListener('click', () => {
      attemptLogin(
        el('login-api-base').value,
        '',
        el('login-remember-session').checked
      );
    });

    // Header
    el('hdr-signout-btn').addEventListener('click', signOut);
    el('hdr-refresh-btn').addEventListener('click', () => {
      refreshOverviewNow().catch((err) => showGlobalStatus('error', err.message));
    });
    el('hdr-poll-toggle').addEventListener('change', (e) => {
      state.pollEnabled = e.target.checked;
      startPolling();
    });

    document.addEventListener('visibilitychange', () => {
      updatePollingBadge();
      if (!state.authenticated) return;
      if (document.hidden) {
        stopPolling();
      } else if (state.pollEnabled) {
        pollOverviewAndJobs();
        startPolling();
      }
    });

    // Sidebar Navigation
    document.querySelectorAll('.side-nav-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        switchSection(btn.getAttribute('data-section'));
      });
    });

    // Jobs Table Controls + Event Delegation
    el('jobs-status-filter').addEventListener('change', () => {
      fetchJobsList()
        .then((jobs) => {
          state.jobs = jobs;
          renderJobsTable(jobs);
        })
        .catch((err) => showGlobalStatus('error', err.message));
    });
    el('jobs-limit-select').addEventListener('change', () => {
      fetchJobsList()
        .then((jobs) => {
          state.jobs = jobs;
          renderJobsTable(jobs);
        })
        .catch((err) => showGlobalStatus('error', err.message));
    });
    el('jobs-refresh-btn').addEventListener('click', () => {
      refreshOverviewNow().catch((err) => showGlobalStatus('error', err.message));
    });
    el('jobs-table-body').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-job-action]');
      if (!btn || btn.disabled) return;
      handleJobAction(btn.getAttribute('data-job-action'), btn.getAttribute('data-job-id'));
    });

    // Topology Interactions
    el('topology-refresh-btn').addEventListener('click', () => {
      refreshTopologyData().catch((err) => showGlobalStatus('error', err.message));
    });
    document.querySelectorAll('.topo-node[data-target-section]').forEach((node) => {
      const target = node.getAttribute('data-target-section');
      node.addEventListener('click', () => switchSection(target));
      node.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          switchSection(target);
        }
      });
    });
    el('topology-summary-grid').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-jump-section]');
      if (!btn) return;
      switchSection(btn.getAttribute('data-jump-section'));
    });

    // Storage Studio
    el('storage-refresh-btn').addEventListener('click', () => {
      refreshStorageSection().catch((err) => showGlobalStatus('error', err.message));
    });
    el('sp-provider').addEventListener('change', updateStorageProviderFields);
    el('sp-reset-btn').addEventListener('click', resetStorageForm);
    el('storage-profile-form').addEventListener('submit', saveStorageProfile);
    el('sp-test-btn').addEventListener('click', testStorageFormConnection);
    el('storage-profiles-list').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-sp-action]');
      if (!btn || btn.disabled) return;
      handleStorageProfileAction(
        btn.getAttribute('data-sp-action'),
        btn.getAttribute('data-sp-id')
      );
    });
    el('copy-cors-json-btn').addEventListener('click', () => {
      copyTextToClipboard(el('playback-cors-json').textContent, 'CORS JSON');
    });

    // Policy Configurator
    el('policy-reload-btn').addEventListener('click', () => {
      loadRuntimePolicy().catch((err) => showGlobalStatus('error', err.message));
    });
    el('pol-worker-executor').addEventListener('change', updateDispatchExecutorVisibility);
    el('pol-media-profile-checks').addEventListener('change', syncCsvFromProfileCheckboxes);
    el('pol-media-profiles-csv').addEventListener('input', syncProfileCheckboxesFromCsv);
    el('pol-dry-run-btn').addEventListener('click', () => submitPolicyBatch(true));
    el('runtime-policy-form').addEventListener('submit', (e) => {
      e.preventDefault();
      submitPolicyBatch(false);
    });

    // Manifests & Rollback
    el('man-load-active-btn').addEventListener('click', () => {
      loadActiveManifestYaml()
        .then(() => showGlobalStatus('info', 'Loaded active redacted manifest YAML.'))
        .catch((err) => showGlobalStatus('error', err.message));
    });
    el('man-upload-file').addEventListener('change', (e) => {
      const file = e.target.files && e.target.files[0];
      if (!file) return;
      const reader = new FileReader();
      reader.onload = () => {
        el('manifest-yaml-editor').value = String(reader.result || '');
        showGlobalStatus('info', `Loaded '${file.name}' into manifest editor.`);
      };
      reader.readAsText(file);
      e.target.value = '';
    });
    el('man-dry-run-btn').addEventListener('click', () => runManifestBatch(true));
    el('man-apply-btn').addEventListener('click', () => {
      if (el('man-prune-check').checked) {
        openConfirmModal(
          'Apply Manifest with Prune?',
          'Prune is enabled: unmanaged global storage profiles absent from this manifest will be deleted.',
          () => runManifestBatch(false)
        );
      } else {
        runManifestBatch(false);
      }
    });
    el('man-revisions-refresh-btn').addEventListener('click', () => {
      loadRevisions().catch((err) => showGlobalStatus('error', err.message));
    });
    el('man-revisions-body').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-rollback-version]');
      if (!btn || btn.disabled) return;
      openRollbackPreview(btn.getAttribute('data-rollback-version'));
    });
    el('man-rollback-cancel-btn').addEventListener('click', () => {
      state.pendingRollbackVersion = null;
      el('man-rollback-preview').classList.add('hidden');
    });
    el('man-rollback-confirm-btn').addEventListener('click', confirmRollback);

    // Audit Trail
    el('audit-refresh-btn').addEventListener('click', () => {
      loadAuditEvents().catch((err) => showGlobalStatus('error', err.message));
    });
    el('audit-limit-select').addEventListener('change', () => {
      loadAuditEvents().catch((err) => showGlobalStatus('error', err.message));
    });
    el('audit-search-input').addEventListener('input', renderAuditTable);
    el('audit-action-filter').addEventListener('change', renderAuditTable);
    el('audit-role-filter').addEventListener('change', renderAuditTable);
    el('audit-outcome-filter').addEventListener('change', renderAuditTable);

    // Blueprints
    el('bp-generate-btn').addEventListener('click', generateBlueprint);
    ['bp-target', 'bp-db', 'bp-topology', 'bp-worker-mode'].forEach((id) => {
      el(id).addEventListener('change', updateStreamctlCliPreview);
    });
    el('bp-copy-btn').addEventListener('click', () => {
      copyTextToClipboard(el('bp-output-code').textContent, 'blueprint template');
    });
    el('bp-download-btn').addEventListener('click', downloadLastBlueprint);
    el('bp-copy-cli-btn').addEventListener('click', () => {
      copyTextToClipboard(el('bp-cli-commands').textContent, 'streamctl CLI commands');
    });

    // Confirmation Modal
    el('confirm-modal-cancel').addEventListener('click', closeConfirmModal);
    el('confirm-modal-ok').addEventListener('click', async () => {
      const cb = state.confirmCallback;
      closeConfirmModal();
      if (cb) await cb();
    });
  }

  function boot() {
    bindEvents();
    updateStorageProviderFields();
    updateDispatchExecutorVisibility();
    el('login-api-base').value = window.location.origin;

    const stored = loadStoredSession();
    if (stored) {
      el('login-api-base').value = stored.apiBase;
      el('login-token').value = stored.token;
      el('login-remember-session').checked = true;
      attemptLogin(stored.apiBase, stored.token, true);
    } else {
      showLoginGate('');
    }
  }

  document.addEventListener('DOMContentLoaded', boot);
})();
