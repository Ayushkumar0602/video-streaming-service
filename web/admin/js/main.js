import {
  AdminApiClient,
  clearStoredSession,
  el,
  loadStoredSession,
  normalizeBaseUrl,
  saveStoredSession,
} from './api.js';
import { bindTimelineDrawer, closeTimelineDrawer } from './components/drawer.js';
import { bindAccessView, refreshAccessData } from './views/access.js';
import { bindComputeView, refreshCompute } from './views/compute.js';
import { bindDiagnosticsView, refreshDiagnostics } from './views/diagnostics.js';
import { bindJobsView, refreshJobs } from './views/jobs.js';
import { bindManifestsView, refreshManifestsAndAudit } from './views/manifests.js';
import { renderOverview } from './views/overview.js';
import { bindStorageView, refreshStorage } from './views/storage.js';
import { bindUploadsView, refreshUploads } from './views/uploads.js';
import { bindVideosView, refreshVideos } from './views/videos.js';
import { bindWorkersView, refreshWorkers } from './views/workers.js';

const POLL_INTERVAL_MS = 5000;
const AUTO_POLL_SECTIONS = new Set([
  'overview',
  'uploads',
  'jobs',
  'videos',
  'workers',
  'diagnostics',
]);

const state = {
  apiBase: window.location.origin,
  token: '',
  rememberSession: false,
  authenticated: false,
  activeSection: 'overview',
  pollEnabled: true,
  pollTimerId: null,
  whoami: null,
  overview: null,
  jobs: [],
  uploads: [],
  storageStatus: null,
  storageProfiles: [],
  editingProfileId: null,
  runtimePolicy: null,
  authPolicy: null,
  apiKeys: [],
  workers: [],
  tenantQuotas: [],
  confirmCallback: null,
  refreshSeq: 0,
};

const api = new AdminApiClient(() => ({ apiBase: state.apiBase, token: state.token }), {
  onUnauthorized: (err) => {
    if (state.authenticated) {
      handleSessionUnauthorized(
        err?.message
          ? `Session expired or unauthorized (401): ${err.message}. Please sign in again.`
          : 'Session expired or unauthorized (401). Please sign in again.'
      );
    }
  },
});

const ctx = {
  api,
  state,
  notify: showBanner,
  confirm: openConfirmModal,
  refreshWhoami: loadWhoamiAndPermissions,
};

function showBanner(type, message) {
  const box = el('global-status-banner');
  if (!box) return;
  box.textContent = message;
  box.className = `alert alert-${type === 'ok' ? 'ok' : type === 'error' ? 'error' : 'info'}`;
  box.classList.remove('hidden');
  clearTimeout(showBanner._timer);
  showBanner._timer = setTimeout(() => box.classList.add('hidden'), 6000);
}

function openConfirmModal(title, body, onConfirm) {
  el('confirm-modal-title').textContent = title;
  el('confirm-modal-body').textContent = body;
  state.confirmCallback = onConfirm;
  el('confirm-modal').classList.remove('hidden');
}

function switchSection(name) {
  state.activeSection = name;
  state.refreshSeq += 1;
  document.querySelectorAll('.side-nav-btn').forEach((btn) => {
    btn.classList.toggle('active', btn.getAttribute('data-section') === name);
  });
  document.querySelectorAll('.ops-section').forEach((sec) => {
    sec.classList.toggle('hidden', sec.id !== `section-${name}`);
  });
  refreshActiveSection().catch((err) => showBanner('error', err.message));
}

async function loadWhoamiAndPermissions() {
  const whoami = await api.whoami();
  state.whoami = whoami;
  el('hdr-principal-badge').textContent = `${whoami.principal} (${(whoami.roles || []).join(',') || 'none'})`;
  el('hdr-auth-mode-badge').textContent = `auth: ${whoami.mode}`;

  const p = whoami.permissions || {};
  el('nav-access')?.classList.toggle('hidden', !p.manage_security);
  el('nav-policy')?.classList.toggle('hidden', !p.manage_manifests);
  el('nav-manifests')?.classList.toggle('hidden', !p.manage_manifests);
  return whoami;
}

function updateLivePulseBar(overview) {
  const q = overview.queue || {};
  const u = overview.uploads || {};
  const workers = Number(overview.online_workers || 0);
  const zombies = Number(overview.zombie_leases || 0);
  const deadDel = Number(overview.deletion_dead_letter || 0);
  const outFailed = Number(overview.outbox_failed || 0);

  if (el('pulse-workers-val')) el('pulse-workers-val').textContent = String(workers);
  if (el('pulse-uploads-val')) el('pulse-uploads-val').textContent = String(u.active_sessions ?? 0);
  if (el('pulse-queue-val')) el('pulse-queue-val').textContent = `${q.queued ?? 0}q / ${q.running ?? 0}r`;
  if (el('pulse-zombies-val')) el('pulse-zombies-val').textContent = String(zombies);
  if (el('pulse-deletions-val')) el('pulse-deletions-val').textContent = String(deadDel);
  if (el('pulse-outbox-val')) el('pulse-outbox-val').textContent = String(outFailed);

  el('pulse-zombies-btn')?.classList.toggle('pulse-alert', zombies > 0);
  el('pulse-deletions-btn')?.classList.toggle('pulse-alert', deadDel > 0);
  el('pulse-outbox-btn')?.classList.toggle('pulse-alert', outFailed > 0);
}

async function refreshCoreTelemetry(
  reqSeq = state.refreshSeq,
  { allowPendingAuth = false } = {},
) {
  const [overview, jobs, storageStatus, uploadsRes, workersRes] = await Promise.allSettled([
    api.getOverview(),
    api.listJobs('', 40),
    api.getStorageStatus(),
    api.listUploads('active', 12),
    api.listWorkers(100),
  ]);
  if (reqSeq !== state.refreshSeq) return false;
  if (overview.status !== 'fulfilled') {
    throw overview.reason;
  }
  if (!allowPendingAuth && !state.authenticated) return false;
  const ov = overview.value;
  state.overview = ov;
  if (jobs.status === 'fulfilled') state.jobs = jobs.value || [];
  if (storageStatus.status === 'fulfilled') state.storageStatus = storageStatus.value;
  if (uploadsRes.status === 'fulfilled') state.uploads = uploadsRes.value || [];
  if (workersRes.status === 'fulfilled') state.workers = workersRes.value || [];

  el('hdr-server-mode').textContent = `mode: ${ov.server_mode || '-'}`;
  el('hdr-db-backend').textContent = `db: ${ov.database_backend || '-'}`;
  el('hdr-default-storage').textContent = `storage: ${ov.active_default_storage || 'local'}`;
  el('hdr-policy-version').textContent = `policy: ${ov.runtime_policy_version ? `v${ov.runtime_policy_version}` : 'default'}`;

  updateLivePulseBar(ov);
  renderOverview(ctx, ov, state.jobs, state.uploads, state.workers);
  return true;
}

async function refreshActiveSection() {
  const reqSeq = ++state.refreshSeq;
  const section = state.activeSection;
  const fresh = await refreshCoreTelemetry(reqSeq);
  if (!fresh || reqSeq !== state.refreshSeq || section !== state.activeSection || !state.authenticated) {
    return;
  }
  switch (section) {
    case 'uploads':
      await refreshUploads(ctx);
      break;
    case 'jobs':
      await refreshJobs(ctx);
      break;
    case 'videos':
      await refreshVideos(ctx);
      break;
    case 'workers':
      await refreshWorkers(ctx);
      break;
    case 'diagnostics':
      await refreshDiagnostics(ctx);
      break;
    case 'access':
      await refreshAccessData(ctx);
      break;
    case 'storage':
      await refreshStorage(ctx);
      break;
    case 'policy':
      await refreshCompute(ctx);
      break;
    case 'manifests':
      await refreshManifestsAndAudit(ctx);
      break;
    default:
      break;
  }
}

async function signIn(apiBase, token, remember) {
  const errBox = el('login-error');
  errBox.textContent = '';
  errBox.classList.add('hidden');

  try {
    state.apiBase = normalizeBaseUrl(apiBase);
  } catch (err) {
    errBox.textContent = err.message;
    errBox.classList.remove('hidden');
    return;
  }
  state.token = String(token || '').trim();
  state.rememberSession = Boolean(remember);

  try {
    await loadWhoamiAndPermissions();
    await refreshCoreTelemetry(state.refreshSeq, { allowPendingAuth: true });
    saveStoredSession(state.rememberSession, state.apiBase, state.token);
    state.authenticated = true;
    el('login-token').value = '';
    el('hdr-api-base').textContent = state.apiBase;
    el('login-gate').classList.add('hidden');
    el('admin-dashboard').classList.remove('hidden');
    switchSection('overview');
    startPolling();
  } catch (err) {
    errBox.textContent = `Sign-in failed: ${err.message}`;
    errBox.classList.remove('hidden');
  }
}

function handleSessionUnauthorized(message) {
  signOut();
  const errBox = el('login-error');
  if (errBox) {
    errBox.textContent = message || 'Session expired or unauthorized (401). Please sign in again.';
    errBox.classList.remove('hidden');
  }
}

function signOut() {
  stopPolling();
  clearStoredSession();
  state.refreshSeq += 1;
  state.authenticated = false;
  state.token = '';
  state.whoami = null;
  state.overview = null;
  state.jobs = [];
  state.uploads = [];
  state.storageStatus = null;
  state.storageProfiles = [];
  state.editingProfileId = null;
  state.runtimePolicy = null;
  state.authPolicy = null;
  state.apiKeys = [];
  state.workers = [];
  state.tenantQuotas = [];
  state.confirmCallback = null;
  closeTimelineDrawer();
  el('create-key-modal')?.classList.add('hidden');
  el('reveal-key-modal')?.classList.add('hidden');
  if (el('reveal-key-secret')) el('reveal-key-secret').textContent = '';
  el('confirm-modal')?.classList.add('hidden');
  el('sp-form-card')?.classList.add('hidden');
  if (el('sp-access-key')) el('sp-access-key').value = '';
  if (el('sp-secret-key')) el('sp-secret-key').value = '';
  const errBox = el('login-error');
  if (errBox) {
    errBox.textContent = '';
    errBox.classList.add('hidden');
  }
  if (el('hdr-poll-status')) {
    el('hdr-poll-status').textContent = state.pollEnabled ? 'Live 5s' : 'Paused';
  }
  el('admin-dashboard').classList.add('hidden');
  el('login-gate').classList.remove('hidden');
  el('login-token').value = '';
}

function startPolling() {
  stopPolling();
  if (!state.pollEnabled) return;
  if (el('hdr-poll-status')) {
    el('hdr-poll-status').textContent = 'Live 5s';
  }
  state.pollTimerId = setInterval(() => {
    if (!state.authenticated || !state.pollEnabled) return;
    if (AUTO_POLL_SECTIONS.has(state.activeSection)) {
      refreshActiveSection().catch((err) => {
        if (err && err.status === 401) {
          handleSessionUnauthorized('Session expired or token revoked (401). Please sign in again.');
          return;
        }
        if (el('hdr-poll-status')) {
          el('hdr-poll-status').textContent = 'Poll Error';
        }
      });
    }
  }, POLL_INTERVAL_MS);
}

function stopPolling() {
  if (state.pollTimerId) {
    clearInterval(state.pollTimerId);
    state.pollTimerId = null;
  }
}

function bootstrap() {
  el('login-api-base').value = window.location.origin;

  el('login-form')?.addEventListener('submit', (ev) => {
    ev.preventDefault();
    signIn(el('login-api-base').value, el('login-token').value, el('login-remember-session').checked);
  });

  el('login-quick-connect-btn')?.addEventListener('click', () => {
    signIn(el('login-api-base').value, '', el('login-remember-session').checked);
  });

  el('hdr-signout-btn')?.addEventListener('click', signOut);
  el('hdr-refresh-btn')?.addEventListener('click', () => {
    refreshActiveSection().catch((err) => showBanner('error', err?.message || 'Refresh failed'));
  });
  el('hdr-poll-toggle')?.addEventListener('change', (ev) => {
    state.pollEnabled = Boolean(ev.target.checked);
    el('hdr-poll-status').textContent = state.pollEnabled ? 'Live 5s' : 'Paused';
    if (state.pollEnabled) startPolling();
    else stopPolling();
  });

  document.querySelectorAll('.side-nav-btn').forEach((btn) => {
    btn.addEventListener('click', () => switchSection(btn.getAttribute('data-section')));
  });

  document.querySelectorAll('.pulse-pill[data-jump-section]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const target = btn.getAttribute('data-jump-section');
      const jobFilter = btn.getAttribute('data-job-filter');
      if (jobFilter !== null && el('jobs-filter-status')) {
        el('jobs-filter-status').value = jobFilter;
      }
      switchSection(target);
    });
  });

  el('confirm-modal-cancel')?.addEventListener('click', () => {
    state.confirmCallback = null;
    el('confirm-modal').classList.add('hidden');
  });
  el('confirm-modal-ok')?.addEventListener('click', async () => {
    const cb = state.confirmCallback;
    state.confirmCallback = null;
    el('confirm-modal').classList.add('hidden');
    if (cb) await cb();
  });

  bindTimelineDrawer();
  bindUploadsView(ctx);
  bindJobsView(ctx);
  bindVideosView(ctx);
  bindWorkersView(ctx);
  bindDiagnosticsView(ctx);
  bindAccessView(ctx);
  bindStorageView(ctx);
  bindComputeView(ctx);
  bindManifestsView(ctx);

  const saved = loadStoredSession();
  if (saved) {
    el('login-api-base').value = saved.apiBase;
    el('login-remember-session').checked = true;
    signIn(saved.apiBase, saved.token, true);
  }
}

document.addEventListener('DOMContentLoaded', bootstrap);
