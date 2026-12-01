import {
  AdminApiClient,
  clearStoredSession,
  el,
  loadStoredSession,
  normalizeBaseUrl,
  saveStoredSession,
} from './api.js';
import { bindAccessView, refreshAccessData } from './views/access.js';
import { bindComputeView, refreshCompute } from './views/compute.js';
import { bindJobsView, refreshJobs } from './views/jobs.js';
import { bindManifestsView, refreshManifestsAndAudit } from './views/manifests.js';
import { renderOverview } from './views/overview.js';
import { bindStorageView, refreshStorage } from './views/storage.js';

const POLL_INTERVAL_MS = 5000;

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
  storageStatus: null,
  storageProfiles: [],
  editingProfileId: null,
  runtimePolicy: null,
  authPolicy: null,
  apiKeys: [],
  confirmCallback: null,
};

const api = new AdminApiClient(() => ({ apiBase: state.apiBase, token: state.token }));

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

async function refreshCoreTelemetry() {
  const [overview, jobs, storageStatus] = await Promise.all([
    api.getOverview(),
    api.listJobs('', 80),
    api.getStorageStatus(),
  ]);
  state.overview = overview;
  state.jobs = jobs || [];
  state.storageStatus = storageStatus;

  el('hdr-server-mode').textContent = `mode: ${overview.server_mode || '-'}`;
  el('hdr-db-backend').textContent = `db: ${overview.database_backend || '-'}`;
  el('hdr-default-storage').textContent = `storage: ${overview.active_default_storage || 'local'}`;
  el('hdr-policy-version').textContent = `policy: ${overview.runtime_policy_version ? `v${overview.runtime_policy_version}` : 'default'}`;

  renderOverview(overview, state.jobs, storageStatus);
}

async function refreshActiveSection() {
  await refreshCoreTelemetry();
  switch (state.activeSection) {
    case 'access':
      await refreshAccessData(ctx);
      break;
    case 'storage':
      await refreshStorage(ctx);
      break;
    case 'policy':
      await refreshCompute(ctx);
      break;
    case 'jobs':
      await refreshJobs(ctx);
      break;
    case 'manifests':
      await refreshManifestsAndAudit(ctx);
      break;
    default:
      break;
  }
}

async function signIn(apiBase, token, remember) {
  state.apiBase = normalizeBaseUrl(apiBase);
  state.token = String(token || '').trim();
  state.rememberSession = Boolean(remember);

  const errBox = el('login-error');
  errBox.textContent = '';
  errBox.classList.add('hidden');

  try {
    await loadWhoamiAndPermissions();
    await refreshCoreTelemetry();
    saveStoredSession(state.rememberSession, state.apiBase, state.token);
    state.authenticated = true;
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

function signOut() {
  stopPolling();
  state.authenticated = false;
  state.token = '';
  state.whoami = null;
  clearStoredSession();
  el('admin-dashboard').classList.add('hidden');
  el('login-gate').classList.remove('hidden');
  el('login-token').value = '';
}

function startPolling() {
  stopPolling();
  if (!state.pollEnabled) return;
  state.pollTimerId = setInterval(() => {
    if (!state.authenticated || !state.pollEnabled) return;
    if (state.activeSection === 'overview' || state.activeSection === 'jobs') {
      refreshActiveSection().catch(() => {});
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
  el('hdr-refresh-btn')?.addEventListener('click', () => refreshActiveSection());
  el('hdr-poll-toggle')?.addEventListener('change', (ev) => {
    state.pollEnabled = Boolean(ev.target.checked);
    el('hdr-poll-status').textContent = state.pollEnabled ? 'Live 5s' : 'Paused';
    if (state.pollEnabled) startPolling();
    else stopPolling();
  });

  document.querySelectorAll('.side-nav-btn').forEach((btn) => {
    btn.addEventListener('click', () => switchSection(btn.getAttribute('data-section')));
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

  bindAccessView(ctx);
  bindStorageView(ctx);
  bindComputeView(ctx);
  bindJobsView(ctx);
  bindManifestsView(ctx);

  const saved = loadStoredSession();
  if (saved) {
    el('login-api-base').value = saved.apiBase;
    el('login-token').value = saved.token;
    el('login-remember-session').checked = true;
    signIn(saved.apiBase, saved.token, true);
  }
}

document.addEventListener('DOMContentLoaded', bootstrap);
