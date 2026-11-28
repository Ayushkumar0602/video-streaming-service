(() => {
  'use strict';

  const TUS_VERSION = '1.0.0';
  const MAX_LOG_ENTRIES = 250;
  const ABR_BANDWIDTH_STORAGE_KEY = 'vss_abr_bandwidth_bps';
  const DEFAULT_ABR_BANDWIDTH_BPS = 5_000_000;
  const MIN_ABR_BANDWIDTH_BPS = 350_000;
  const MAX_ABR_BANDWIDTH_BPS = 50_000_000;
  const ABR_EWMA_ALPHA = 0.3;

  const state = {
    apiBase: defaultApiBase(),
    authToken: '',
    autoRefresh: true,
    pollTimer: null,
    telemetryTimer: null,
    transcodePollTimer: null,
    serverLogsPollTimer: null,
    serverLogsAutoPoll: false,
    health: null,
    videos: [],
    selectedVideo: null,
    customStreamUrl: '',
    protocol: 'hls', // 'hls' | 'dash'
    activeProfilesFilter: '',
    hls: null,
    shaka: null,
    qualityOptions: [],
    selectedQualityValue: '-1',
    activeQualityValue: null,
    pendingSwitchReason: 'initial',
    hlsPrevLevelIndex: -1,
    shakaPrevTrackId: null,
    lastShakaBandwidthPersistedAt: 0,
    clientLogs: [],
    serverLogs: [],
    logFilter: 'all', // 'all' | 'abr' | 'network' | 'server' | 'error'
    nextLogId: 1,
    upload: {
      file: null,
      videoId: null,
      uploadId: null,
      uploadUrl: null,
      offset: 0,
      totalBytes: 0,
      paused: false,
      inFlight: false,
      abortController: null,
      xhr: null,
    },
  };

  const dom = {};

  function defaultApiBase() {
    if (window.location.protocol === 'http:' || window.location.protocol === 'https:') {
      return window.location.origin;
    }
    return 'http://127.0.0.1:8080';
  }

  function normalizeBaseUrl(raw) {
    const trimmed = (raw || '').trim().replace(/\/+$/, '');
    return trimmed || defaultApiBase();
  }

  function apiUrl(path) {
    if (/^https?:\/\//i.test(path)) {
      return path;
    }
    const cleanPath = path.startsWith('/') ? path : `/${path}`;
    return `${state.apiBase}${cleanPath}`;
  }

  function isApiOriginUrl(targetUrl) {
    try {
      const target = new URL(targetUrl, window.location.origin);
      const api = new URL(state.apiBase, window.location.origin);
      return target.origin === api.origin;
    } catch {
      return false;
    }
  }

  function authHeaders(extra = {}) {
    const headers = { ...extra };
    if (state.authToken) {
      headers.Authorization = `Bearer ${state.authToken}`;
    }
    return headers;
  }

  function clampBandwidthBps(bps) {
    if (!Number.isFinite(bps) || bps <= 0) return DEFAULT_ABR_BANDWIDTH_BPS;
    return Math.min(MAX_ABR_BANDWIDTH_BPS, Math.max(MIN_ABR_BANDWIDTH_BPS, Math.round(bps)));
  }

  function getInitialBandwidthBps() {
    try {
      const raw = window.localStorage.getItem(ABR_BANDWIDTH_STORAGE_KEY);
      if (raw !== null) {
        const parsed = Number(raw);
        if (Number.isFinite(parsed) && parsed > 0) {
          return clampBandwidthBps(parsed);
        }
      }
    } catch {
      // Ignore storage access errors in private browsing or restricted contexts.
    }
    return DEFAULT_ABR_BANDWIDTH_BPS;
  }

  function persistBandwidthBps(measuredBps) {
    if (!Number.isFinite(measuredBps) || measuredBps <= 0) {
      return getInitialBandwidthBps();
    }
    const prev = getInitialBandwidthBps();
    const clampedMeasured = clampBandwidthBps(measuredBps);
    const ewma = prev * (1 - ABR_EWMA_ALPHA) + clampedMeasured * ABR_EWMA_ALPHA;
    const next = clampBandwidthBps(ewma);
    try {
      window.localStorage.setItem(ABR_BANDWIDTH_STORAGE_KEY, String(next));
    } catch {
      // Ignore storage access errors.
    }
    return next;
  }

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  function formatBytes(bytes) {
    if (!Number.isFinite(bytes) || bytes < 0) return '0 B';
    if (bytes < 1024) return `${bytes} B`;
    const units = ['KiB', 'MiB', 'GiB', 'TiB'];
    let value = bytes;
    let idx = -1;
    while (value >= 1024 && idx < units.length - 1) {
      value /= 1024;
      idx += 1;
    }
    return `${value.toFixed(value >= 100 ? 0 : value >= 10 ? 1 : 2)} ${units[idx]}`;
  }

  function formatDuration(secs) {
    if (!Number.isFinite(secs) || secs <= 0) return '—';
    const mins = Math.floor(secs / 60);
    const rem = (secs % 60).toFixed(1).padStart(4, '0');
    return `${mins}:${rem}`;
  }

  function formatBitrate(bps) {
    if (!Number.isFinite(bps) || bps <= 0) return '—';
    if (bps >= 1_000_000) return `${(bps / 1_000_000).toFixed(2)} Mbps`;
    return `${Math.round(bps / 1000)} kbps`;
  }

  function formatTimeLabel(isoOrDate) {
    const date = isoOrDate instanceof Date ? isoOrDate : new Date(isoOrDate);
    if (Number.isNaN(date.getTime())) return '--:--:--';
    return date.toLocaleTimeString('en-GB', { hour12: false });
  }

  function mapServerLogLevel(rawLevel) {
    const upper = String(rawLevel || '').toUpperCase();
    if (upper === 'ERROR') return 'err';
    if (upper === 'WARN') return 'warn';
    if (upper === 'DEBUG' || upper === 'TRACE') return 'ok';
    return 'info';
  }

  function categoryBadgeInfo(entry) {
    if (entry.source === 'server' || entry.category === 'server') {
      return { label: 'SERVER', cls: 'server' };
    }
    if (entry.category === 'abr') return { label: 'ABR', cls: 'abr' };
    if (entry.category === 'network') return { label: 'NET', cls: 'network' };
    if (entry.category === 'error' || entry.level === 'err') return { label: 'ERR', cls: 'error' };
    return { label: 'APP', cls: 'general' };
  }

  function matchesLogFilter(entry, filter) {
    if (filter === 'all') return true;
    if (filter === 'server') return entry.source === 'server' || entry.category === 'server';
    if (filter === 'abr') return entry.category === 'abr';
    if (filter === 'network') return entry.category === 'network';
    if (filter === 'error') {
      return entry.category === 'error'
        || entry.level === 'err'
        || String(entry.rawLevel || '').toUpperCase() === 'ERROR';
    }
    return true;
  }

  function renderDiagnosticsLogs() {
    if (!dom.eventLog) return;
    const merged = [...state.clientLogs, ...state.serverLogs]
      .filter((entry) => matchesLogFilter(entry, state.logFilter))
      .sort((a, b) => b.timestampMs - a.timestampMs)
      .slice(0, MAX_LOG_ENTRIES);

    if (merged.length === 0) {
      dom.eventLog.replaceChildren(
        el('div', 'muted', 'No diagnostic entries match the current filter.'),
      );
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const entry of merged) {
      const row = el('div', 'log-entry');
      row.appendChild(el('span', 'log-time', entry.timeLabel));
      const badge = categoryBadgeInfo(entry);
      row.appendChild(el('span', `log-cat-badge log-cat-${badge.cls}`, badge.label));
      const text = entry.target ? `[${entry.target}] ${entry.message}` : entry.message;
      row.appendChild(el('span', `log-level-${entry.level}`, text));
      fragment.appendChild(row);
    }
    dom.eventLog.replaceChildren(fragment);
  }

  function logEvent(level, message, category = 'general', details = null) {
    const now = new Date();
    const resolvedCategory = category === 'general' && level === 'err' ? 'error' : category;
    state.clientLogs.unshift({
      id: `client-${state.nextLogId++}`,
      timestamp: now.toISOString(),
      timestampMs: now.getTime(),
      timeLabel: formatTimeLabel(now),
      level,
      category: resolvedCategory,
      source: 'client',
      message,
      details,
    });
    if (state.clientLogs.length > MAX_LOG_ENTRIES) {
      state.clientLogs.length = MAX_LOG_ENTRIES;
    }
    renderDiagnosticsLogs();
  }

  async function fetchServerLogs(manual = false) {
    try {
      const res = await apiFetch('/v1/diagnostics/logs?limit=100');
      if (!res.ok) {
        if (manual) {
          const msg = await safeReadErrorMessage(res);
          logEvent('warn', `GET /v1/diagnostics/logs -> ${res.status}: ${msg}`, 'network');
        }
        return;
      }
      const data = await res.json();
      const rawLogs = Array.isArray(data.logs) ? data.logs : [];
      state.serverLogs = rawLogs.map((entry, idx) => {
        const tsMs = Date.parse(entry.timestamp || '') || Date.now();
        return {
          id: `server-${idx}-${tsMs}`,
          timestamp: entry.timestamp || new Date(tsMs).toISOString(),
          timestampMs: tsMs,
          timeLabel: formatTimeLabel(new Date(tsMs)),
          level: mapServerLogLevel(entry.level),
          rawLevel: entry.level || 'INFO',
          category: 'server',
          source: 'server',
          target: entry.target || 'server',
          message: entry.message || '',
        };
      });
      renderDiagnosticsLogs();
      if (manual) {
        logEvent('ok', `Fetched ${state.serverLogs.length} server diagnostic log entries`, 'network');
      }
    } catch (err) {
      if (manual) {
        logEvent('err', `Server logs fetch failed: ${err.message}`, 'error');
      }
    }
  }

  function exportDiagnosticsJson() {
    const payload = {
      exported_at: new Date().toISOString(),
      api_base: state.apiBase,
      video_id: state.selectedVideo?.id || null,
      custom_stream_url: state.customStreamUrl || null,
      protocol: state.protocol,
      abr_bandwidth_bps: getInitialBandwidthBps(),
      client_logs: state.clientLogs,
      server_logs: state.serverLogs,
    };
    const blob = new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = 'stream-diagnostics.json';
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(url);
    logEvent('ok', 'Exported client + server diagnostics to stream-diagnostics.json', 'general');
  }

  function setConnectionPill(kind, text) {
    dom.connectionPill.className = `status-pill status-${kind}`;
    dom.connectionPill.textContent = text;
  }

  function cacheDom() {
    const ids = [
      'api-base-input', 'auth-token-input', 'apply-config-btn', 'auto-refresh-toggle',
      'refresh-now-btn', 'connection-pill', 'health-updated-at', 'health-mode',
      'health-storage', 'health-encoder', 'health-concurrency', 'health-tools',
      'health-profiles', 'count-uploading', 'count-queued', 'count-processing',
      'count-ready', 'count-failed', 'probe-tus-options-btn', 'dropzone', 'file-input',
      'selected-file-label', 'upload-title-input', 'upload-webhook-input',
      'upload-mode-select', 'chunk-size-field', 'chunk-size-select', 'start-upload-btn',
      'pause-upload-btn', 'resume-upload-btn', 'reset-upload-btn', 'upload-stage-label',
      'upload-bytes-label', 'upload-progress-bar', 'transcode-stage-label',
      'transcode-pct-label', 'transcode-progress-bar', 'library-count',
      'video-library-list', 'active-video-summary', 'selected-video-links',
      'selected-copy-watch-btn', 'selected-open-watch-btn', 'selected-copy-hls-btn',
      'selected-copy-dash-btn', 'proto-hls-btn', 'proto-dash-btn',
      'reload-player-btn', 'video-player', 'quality-hud', 'quality-hud-primary',
      'quality-hud-secondary', 'custom-stream-url', 'play-custom-url-btn',
      'quality-select', 'quality-pills', 'profile-checkboxes',
      'profiles-custom-input', 'apply-profiles-btn', 'test-invalid-profiles-btn',
      'profiles-feedback', 'tel-engine', 'tel-resolution', 'tel-bitrate', 'tel-buffer',
      'tel-frames', 'tel-renditions', 'selected-renditions-panel', 'probe-master-btn',
      'probe-mpd-btn', 'probe-init-btn', 'probe-seg-btn', 'probe-url', 'probe-status',
      'probe-ctype', 'probe-crange', 'probe-cache', 'probe-clen', 'probe-preview',
      'server-logs-auto-toggle', 'refresh-server-logs-btn', 'export-logs-btn',
      'clear-log-btn', 'log-filter-pills', 'event-log',
    ];
    for (const id of ids) {
      const camel = id.replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
      dom[camel] = document.getElementById(id);
    }
  }

  async function apiFetch(path, options = {}) {
    const headers = authHeaders(options.headers || {});
    return fetch(apiUrl(path), { ...options, headers });
  }

  async function pollSystemState(manual = false) {
    try {
      const [healthRes, videosRes] = await Promise.all([
        apiFetch('/healthz'),
        apiFetch('/v1/videos?limit=50&offset=0'),
      ]);

      if (!healthRes.ok) {
        throw new Error(`/healthz returned HTTP ${healthRes.status}`);
      }
      const health = await healthRes.json();
      state.health = health;
      renderHealth(health);

      if (videosRes.ok) {
        const data = await videosRes.json();
        state.videos = Array.isArray(data.videos) ? data.videos : [];
        renderCounts(state.videos);
        renderVideoLibrary(state.videos);
        syncSelectedVideoFromList();
      } else {
        const errText = await safeReadErrorMessage(videosRes);
        logEvent('warn', `GET /v1/videos -> ${videosRes.status}: ${errText}`);
      }

      setConnectionPill('ready', `Connected (${health.mode})`);
      dom.healthUpdatedAt.textContent = `Last poll: ${new Date().toLocaleTimeString('en-GB', { hour12: false })}`;
      if (manual) {
        logEvent('ok', `Refreshed /healthz & /v1/videos (${state.videos.length} videos)`);
      }
    } catch (err) {
      setConnectionPill('failed', 'Disconnected');
      logEvent('err', `Poll failed: ${err.message}`);
    }
  }

  function renderHealth(health) {
    dom.healthMode.textContent = `${health.status || 'ok'} / ${health.mode || '—'}`;
    dom.healthStorage.textContent = health.storage_backend || '—';
    dom.healthEncoder.textContent = health.encoder || '—';
    dom.healthConcurrency.textContent = String(health.max_concurrent_jobs ?? '—');

    dom.healthTools.replaceChildren(
      makeToolBadge('ffmpeg', health.ffmpeg_available),
      makeToolBadge('ffprobe', health.ffprobe_available),
      makeToolBadge('shaka', health.shaka_available),
    );

    const profiles = Array.isArray(health.profiles) ? health.profiles : [];
    dom.healthProfiles.replaceChildren(
      ...profiles.map((p) => el('span', 'badge badge-info', p)),
    );
  }

  function makeToolBadge(name, available) {
    return el(
      'span',
      `badge ${available ? 'badge-ok' : 'badge-warn'}`,
      `${name}: ${available ? 'ok' : 'missing'}`,
    );
  }

  function renderCounts(videos) {
    const counts = { uploading: 0, queued: 0, processing: 0, ready: 0, failed: 0 };
    for (const v of videos) {
      if (Object.prototype.hasOwnProperty.call(counts, v.status)) {
        counts[v.status] += 1;
      }
    }
    dom.countUploading.textContent = String(counts.uploading);
    dom.countQueued.textContent = String(counts.queued);
    dom.countProcessing.textContent = String(counts.processing);
    dom.countReady.textContent = String(counts.ready);
    dom.countFailed.textContent = String(counts.failed);
  }

  function renderVideoLibrary(videos) {
    dom.libraryCount.textContent = `${videos.length} video${videos.length === 1 ? '' : 's'}`;
    if (videos.length === 0) {
      dom.videoLibraryList.replaceChildren(
        el('p', 'empty-state', 'No videos yet. Drop a file in the Upload Tester to begin.'),
      );
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const video of videos) {
      const isSelected = state.selectedVideo && state.selectedVideo.id === video.id;
      const card = el('article', `video-card${isSelected ? ' selected' : ''}`);

      const posterBox = el('div', 'poster-box');
      if (video.poster_url && video.status === 'ready') {
        const img = document.createElement('img');
        img.src = apiUrl(video.poster_url);
        img.alt = 'Video poster';
        img.loading = 'lazy';
        img.addEventListener('error', () => {
          posterBox.replaceChildren(el('span', null, 'NO POSTER'));
        });
        posterBox.appendChild(img);
      } else {
        posterBox.appendChild(el('span', null, video.status.toUpperCase()));
      }

      const info = el('div', 'video-info');
      const titleRow = el('div', 'video-title-row');
      const displayName = video.title || video.original_filename || video.id;
      titleRow.appendChild(el('span', 'video-title', displayName));

      const statusText = video.status === 'processing'
        ? `${video.status} ${video.progress_pct}%`
        : video.status;
      titleRow.appendChild(el('span', `status-pill status-${video.status}`, statusText));
      info.appendChild(titleRow);

      const metaLine = el('div', 'video-meta-line');
      const resLabel = video.source_width && video.source_height
        ? `${video.source_width}x${video.source_height}`
        : '—';
      metaLine.appendChild(el('span', null, `ID: ${video.id.slice(0, 13)}…`));
      metaLine.appendChild(el('span', null, `Dur: ${formatDuration(video.duration_secs)}`));
      metaLine.appendChild(el('span', null, `Res: ${resLabel}`));
      metaLine.appendChild(el('span', null, video.has_dash ? 'HLS + DASH' : 'HLS only'));
      info.appendChild(metaLine);

      if (video.error_message) {
        info.appendChild(el('div', 'video-error', `Error: ${video.error_message}`));
      }

      const actions = el('div', 'btn-row');
      const inspectBtn = el(
        'button',
        'btn btn-secondary btn-sm',
        video.status === 'ready' ? 'Play / Inspect' : 'Inspect',
      );
      inspectBtn.type = 'button';
      inspectBtn.addEventListener('click', () => selectVideo(video.id));
      actions.appendChild(inspectBtn);

      const copyHlsBtn = el('button', 'btn btn-ghost btn-sm', 'Copy HLS URL');
      copyHlsBtn.type = 'button';
      copyHlsBtn.addEventListener('click', () => copyUrlToClipboard(video.hls_url, 'HLS URL'));
      actions.appendChild(copyHlsBtn);

      const copyDashBtn = el('button', 'btn btn-ghost btn-sm', 'Copy DASH URL');
      copyDashBtn.type = 'button';
      copyDashBtn.disabled = !video.has_dash || !video.dash_url;
      copyDashBtn.addEventListener('click', () => {
        if (video.dash_url) copyUrlToClipboard(video.dash_url, 'DASH URL');
      });
      actions.appendChild(copyDashBtn);

      const copyWatchBtn = el('button', 'btn btn-ghost btn-sm', 'Copy Watch Link');
      copyWatchBtn.type = 'button';
      copyWatchBtn.addEventListener('click', () => copyWatchLink(video));
      actions.appendChild(copyWatchBtn);

      const openWatchBtn = el('button', 'btn btn-ghost btn-sm', 'Open Watch Tab');
      openWatchBtn.type = 'button';
      openWatchBtn.addEventListener('click', () => openWatchTab(video.id));
      actions.appendChild(openWatchBtn);

      const deleteBtn = el('button', 'btn btn-danger btn-sm', 'Delete (Cancel)');
      deleteBtn.type = 'button';
      deleteBtn.addEventListener('click', () => deleteVideo(video.id));
      actions.appendChild(deleteBtn);

      info.appendChild(actions);
      card.appendChild(posterBox);
      card.appendChild(info);
      fragment.appendChild(card);
    }

    dom.videoLibraryList.replaceChildren(fragment);
  }

  function syncSelectedVideoFromList() {
    if (!state.selectedVideo) return;
    const match = state.videos.find((v) => v.id === state.selectedVideo.id);
    if (!match) return;
    const prevStatus = state.selectedVideo.status;
    state.selectedVideo = { ...state.selectedVideo, ...match };
    if (prevStatus !== 'ready' && match.status === 'ready') {
      selectVideo(match.id);
    }
  }

  function buildWatchUrl(video) {
    const originBase = (window.location.protocol === 'http:' || window.location.protocol === 'https:')
      ? window.location.origin
      : state.apiBase;
    return new URL(video.watch_url || `/watch/${video.id}`, originBase).toString();
  }

  async function copyWatchLink(video) {
    const watchUrl = buildWatchUrl(video);
    try {
      await navigator.clipboard.writeText(watchUrl);
      logEvent('ok', `Copied Watch Link: ${watchUrl}`, 'general');
    } catch {
      logEvent('info', `Watch Link: ${watchUrl}`, 'general');
    }
  }

  function openWatchTab(videoId) {
    const target = `/?video=${encodeURIComponent(videoId)}`;
    window.open(target, '_blank', 'noopener');
  }

  async function copyUrlToClipboard(relOrAbs, label) {
    const full = apiUrl(relOrAbs);
    try {
      await navigator.clipboard.writeText(full);
      logEvent('ok', `Copied ${label}: ${full}`, 'general');
    } catch {
      logEvent('info', `${label}: ${full}`, 'general');
    }
  }

  async function deleteVideo(videoId) {
    try {
      const res = await apiFetch(`/v1/videos/${encodeURIComponent(videoId)}`, {
        method: 'DELETE',
      });
      if (res.status === 204 || res.ok) {
        logEvent('ok', `DELETE /v1/videos/${videoId} -> ${res.status}`, 'network');
        if (state.selectedVideo && state.selectedVideo.id === videoId) {
          clearActivePlayer();
        }
        await pollSystemState(false);
      } else {
        const msg = await safeReadErrorMessage(res);
        logEvent('err', `DELETE /v1/videos/${videoId} -> ${res.status}: ${msg}`, 'error');
      }
    } catch (err) {
      logEvent('err', `Delete failed: ${err.message}`, 'error');
    }
  }

  async function selectVideo(videoId, { updateHistory = true } = {}) {
    try {
      const res = await apiFetch(`/v1/videos/${encodeURIComponent(videoId)}`);
      if (!res.ok) {
        const msg = await safeReadErrorMessage(res);
        logEvent('err', `GET /v1/videos/${videoId} -> ${res.status}: ${msg}`, 'error');
        return;
      }
      const video = await res.json();
      state.selectedVideo = video;
      state.customStreamUrl = '';
      if (updateHistory && window.history && typeof window.history.replaceState === 'function') {
        window.history.replaceState(null, '', `?video=${encodeURIComponent(video.id)}`);
      }
      logEvent(
        'info',
        `Selected video ${video.id} (${video.status}, ${Array.isArray(video.renditions) ? video.renditions.length : 0} renditions)`,
        'general',
      );
      renderSelectedVideoDetails(video);
      renderVideoLibrary(state.videos);

      if (video.status === 'ready') {
        if (state.protocol === 'dash' && !video.has_dash) {
          state.protocol = 'hls';
        }
        await loadActiveStream();
      } else {
        await destroyPlayers();
        dom.telEngine.textContent = video.status;
        await probeEndpoint(video.hls_url, { label: 'GET master.m3u8' });
      }
    } catch (err) {
      logEvent('err', `Inspect failed: ${err.message}`, 'error');
    }
  }

  function renderSelectedVideoDetails(video) {
    const title = video.title || video.original_filename || video.id;
    dom.activeVideoSummary.textContent = `${title} · ${video.id} · status=${video.status}`;
    dom.selectedVideoLinks.hidden = false;
    dom.selectedCopyDashBtn.disabled = !video.has_dash || !video.dash_url;

    dom.protoHlsBtn.disabled = video.status !== 'ready';
    dom.protoDashBtn.disabled = video.status !== 'ready' || !video.has_dash;
    dom.protoHlsBtn.classList.toggle('active', state.protocol === 'hls');
    dom.protoDashBtn.classList.toggle('active', state.protocol === 'dash');
    dom.reloadPlayerBtn.disabled = video.status !== 'ready';
    dom.applyProfilesBtn.disabled = video.status !== 'ready';
    dom.testInvalidProfilesBtn.disabled = video.status !== 'ready';

    dom.probeMasterBtn.disabled = false;
    dom.probeMpdBtn.disabled = false;
    dom.probeInitBtn.disabled = video.status !== 'ready';
    dom.probeSegBtn.disabled = video.status !== 'ready';

    const renditions = Array.isArray(video.renditions) ? video.renditions : [];
    dom.telRenditions.textContent = String(renditions.length);
    dom.selectedRenditionsPanel.replaceChildren(
      ...renditions.map((r) => el(
        'span',
        'badge badge-info',
        `${r.profile_name}: ${r.width}x${r.height} @ ${r.bitrate_kbps} kbps (${r.codec})`,
      )),
    );

    const profileNames = renditions.length > 0
      ? renditions.map((r) => r.profile_name)
      : (state.health?.profiles || []);

    const checkboxes = profileNames.map((name) => {
      const wrap = el('label', 'toggle-pill');
      const cb = document.createElement('input');
      cb.type = 'checkbox';
      cb.value = name;
      cb.checked = !state.activeProfilesFilter
        || state.activeProfilesFilter.split(',').map((s) => s.trim()).includes(name);
      cb.addEventListener('change', () => {
        const checked = Array.from(dom.profileCheckboxes.querySelectorAll('input:checked'))
          .map((input) => input.value);
        dom.profilesCustomInput.value = checked.join(',');
      });
      wrap.appendChild(cb);
      wrap.appendChild(el('span', null, name));
      return wrap;
    });
    dom.profileCheckboxes.replaceChildren(...checkboxes);
  }

  function clearActivePlayer() {
    destroyPlayers();
    state.selectedVideo = null;
    state.customStreamUrl = '';
    if (window.history && typeof window.history.replaceState === 'function' && window.location.search) {
      window.history.replaceState(null, '', window.location.pathname);
    }
    dom.activeVideoSummary.textContent = 'Select a ready video from the library to play and inspect';
    dom.selectedVideoLinks.hidden = true;
    dom.protoHlsBtn.disabled = true;
    dom.protoDashBtn.disabled = true;
    dom.reloadPlayerBtn.disabled = true;
    dom.applyProfilesBtn.disabled = true;
    dom.testInvalidProfilesBtn.disabled = true;
    dom.probeMasterBtn.disabled = true;
    dom.probeMpdBtn.disabled = true;
    dom.probeInitBtn.disabled = true;
    dom.probeSegBtn.disabled = true;
    dom.selectedRenditionsPanel.replaceChildren();
    dom.profileCheckboxes.replaceChildren();
    dom.telEngine.textContent = '—';
    dom.telResolution.textContent = '—';
    dom.telBitrate.textContent = '—';
    dom.telBuffer.textContent = '—';
    dom.telFrames.textContent = '—';
    dom.telRenditions.textContent = '—';
  }

  async function destroyPlayers() {
    if (state.hls) {
      state.hls.destroy();
      state.hls = null;
    }
    if (state.shaka) {
      try {
        await state.shaka.destroy();
      } catch {
        // Ignore teardown errors on already-detached instances.
      }
      state.shaka = null;
    }
    state.qualityOptions = [];
    state.selectedQualityValue = '-1';
    state.activeQualityValue = null;
    state.pendingSwitchReason = 'initial';
    state.hlsPrevLevelIndex = -1;
    state.shakaPrevTrackId = null;

    dom.videoPlayer.removeAttribute('src');
    dom.videoPlayer.load();
    dom.qualitySelect.replaceChildren(new Option('Auto (ABR)', '-1'));
    dom.qualitySelect.value = '-1';
    dom.qualitySelect.disabled = true;
    dom.qualityPills.replaceChildren();
    hideQualityHud();
  }

  function hideQualityHud() {
    if (!dom.qualityHud) return;
    dom.qualityHud.classList.add('hidden');
    dom.qualityHudPrimary.textContent = '— · Auto';
    dom.qualityHudSecondary.textContent = '— · Buf 0.0s';
  }

  function getBufferedAheadSeconds(videoEl) {
    if (!videoEl || !videoEl.buffered) return 0;
    const t = videoEl.currentTime || 0;
    for (let i = 0; i < videoEl.buffered.length; i += 1) {
      if (t >= videoEl.buffered.start(i) && t <= videoEl.buffered.end(i)) {
        return Math.max(0, videoEl.buffered.end(i) - t);
      }
    }
    return 0;
  }

  function currentMasterUrl() {
    if (!state.selectedVideo) return '';
    const basePath = state.selectedVideo.hls_url;
    const filter = state.activeProfilesFilter.trim();
    if (!filter) return apiUrl(basePath);
    return apiUrl(`${basePath}?profiles=${encodeURIComponent(filter)}`);
  }

  async function loadActiveStream() {
    if (state.customStreamUrl) {
      await playCustomStreamUrl(state.customStreamUrl, { preserveProtocol: true });
      return;
    }

    const video = state.selectedVideo;
    if (!video || video.status !== 'ready') return;

    await destroyPlayers();
    dom.protoHlsBtn.classList.toggle('active', state.protocol === 'hls');
    dom.protoDashBtn.classList.toggle('active', state.protocol === 'dash');

    if (state.protocol === 'dash') {
      await attachShakaDash(apiUrl(video.dash_url || `/streams/${video.id}/manifest.mpd`));
    } else {
      await attachHls(currentMasterUrl());
    }
  }

  async function playCustomStreamUrl(rawUrl, { preserveProtocol = false } = {}) {
    const trimmed = (rawUrl || '').trim();
    if (!trimmed) {
      logEvent('warn', 'Enter an .m3u8 or .mpd URL to play', 'general');
      return;
    }

    let resolvedUrl = trimmed;
    if (!/^https?:\/\//i.test(trimmed)) {
      resolvedUrl = apiUrl(trimmed);
    }

    let isDash = state.protocol === 'dash';
    if (!preserveProtocol) {
      try {
        const parsed = new URL(resolvedUrl, window.location.origin);
        isDash = parsed.pathname.toLowerCase().endsWith('.mpd') || resolvedUrl.toLowerCase().includes('.mpd');
      } catch {
        isDash = resolvedUrl.toLowerCase().includes('.mpd');
      }
      state.protocol = isDash ? 'dash' : 'hls';
    }

    state.selectedVideo = null;
    state.customStreamUrl = resolvedUrl;
    if (window.history && typeof window.history.replaceState === 'function' && window.location.search) {
      window.history.replaceState(null, '', window.location.pathname);
    }
    renderVideoLibrary(state.videos);

    dom.selectedVideoLinks.hidden = true;
    dom.activeVideoSummary.textContent = `Custom stream · ${resolvedUrl}`;
    dom.protoHlsBtn.disabled = false;
    dom.protoDashBtn.disabled = false;
    dom.protoHlsBtn.classList.toggle('active', state.protocol === 'hls');
    dom.protoDashBtn.classList.toggle('active', state.protocol === 'dash');
    dom.reloadPlayerBtn.disabled = false;
    dom.applyProfilesBtn.disabled = true;
    dom.testInvalidProfilesBtn.disabled = true;
    dom.probeMasterBtn.disabled = true;
    dom.probeMpdBtn.disabled = true;
    dom.probeInitBtn.disabled = true;
    dom.probeSegBtn.disabled = true;
    dom.selectedRenditionsPanel.replaceChildren();
    dom.profileCheckboxes.replaceChildren();
    dom.telRenditions.textContent = '—';

    await destroyPlayers();
    logEvent('info', `Loading custom ${state.protocol.toUpperCase()} stream: ${resolvedUrl}`, 'network');
    if (state.protocol === 'dash') {
      await attachShakaDash(resolvedUrl);
    } else {
      await attachHls(resolvedUrl);
    }
  }

  function extractFragFilename(frag) {
    const raw = frag?.relurl || frag?.url || '';
    if (!raw) return 'segment';
    const clean = raw.split('?')[0].split('#')[0];
    const lastSlash = clean.lastIndexOf('/');
    return lastSlash >= 0 ? clean.slice(lastSlash + 1) || clean : clean;
  }

  function formatRungShort(levelOrTrack, fallbackIdx) {
    if (levelOrTrack && Number(levelOrTrack.height) > 0) {
      return `${levelOrTrack.height}p`;
    }
    return fallbackIdx !== undefined ? `L${fallbackIdx}` : '—';
  }

  async function attachHls(streamUrl) {
    dom.profilesFeedback.textContent = '';

    // Pre-flight manifest fetch for API-hosted streams to surface 202/400/404 cleanly.
    if (isApiOriginUrl(streamUrl)) {
      try {
        const probeRes = await fetch(streamUrl, { headers: authHeaders() });
        if (!probeRes.ok) {
          const msg = await safeReadErrorMessage(probeRes);
          dom.profilesFeedback.textContent = `HTTP ${probeRes.status}: ${msg}`;
          logEvent('err', `HLS manifest ${streamUrl} -> ${probeRes.status}: ${msg}`, 'error');
          return;
        }
      } catch (err) {
        dom.profilesFeedback.textContent = `Fetch error: ${err.message}`;
        logEvent('err', `HLS manifest check failed: ${err.message}`, 'error');
        return;
      }
    }

    if (window.Hls && window.Hls.isSupported()) {
      const initialBandwidthBps = getInitialBandwidthBps();
      const sendAuth = Boolean(state.authToken && isApiOriginUrl(streamUrl));
      const hls = new window.Hls({
        enableWorker: true,
        startLevel: -1,
        testBandwidth: true,
        abrEwmaDefaultEstimate: initialBandwidthBps,
        abrBandWidthFactor: 0.9,
        abrBandWidthUpFactor: 0.7,
        maxBufferLength: 18,
        maxMaxBufferLength: 30,
        backBufferLength: 30,
        maxBufferSize: 40 * 1000 * 1000,
        startFragPrefetch: false,
        xhrSetup: (xhr, url) => {
          if (sendAuth && (!url || isApiOriginUrl(url))) {
            xhr.setRequestHeader('Authorization', `Bearer ${state.authToken}`);
          }
        },
      });
      state.hls = hls;
      state.pendingSwitchReason = 'initial';
      state.hlsPrevLevelIndex = -1;
      dom.telEngine.textContent = 'hls.js';
      dom.qualityHud.classList.remove('hidden');

      hls.on(window.Hls.Events.MANIFEST_PARSED, (_evt, data) => {
        const levels = data.levels || hls.levels || [];
        populateHlsQualitySelector(levels);
        const rungsDesc = levels.map((l, i) => formatRungShort(l, i)).join(', ') || 'none';
        logEvent(
          'ok',
          `MANIFEST_PARSED (${levels.length} rungs: ${rungsDesc}; initial bw=${formatBitrate(initialBandwidthBps)})`,
          'abr',
        );
        updateQualityUi();
      });

      hls.on(window.Hls.Events.LEVEL_SWITCHING, (_evt, data) => {
        const nextIdx = data.level;
        const nextLvl = hls.levels[nextIdx];
        const prevLvl = state.hlsPrevLevelIndex >= 0 ? hls.levels[state.hlsPrevLevelIndex] : null;
        const reason = state.pendingSwitchReason || 'abr';
        const prevDesc = prevLvl ? formatRungShort(prevLvl, state.hlsPrevLevelIndex) : 'init';
        const nextDesc = nextLvl ? formatRungShort(nextLvl, nextIdx) : `L${nextIdx}`;
        const resStr = nextLvl && nextLvl.width && nextLvl.height ? `${nextLvl.width}x${nextLvl.height}` : '—';
        const kbpsStr = nextLvl?.bitrate ? `${Math.round(nextLvl.bitrate / 1000)} kbps` : '—';
        logEvent(
          'info',
          `LEVEL_SWITCHING [${reason}] ${prevDesc} -> ${nextDesc} (${resStr}, ${kbpsStr})`,
          'abr',
        );
      });

      hls.on(window.Hls.Events.LEVEL_SWITCHED, (_evt, data) => {
        const nextIdx = data.level;
        const nextLvl = hls.levels[nextIdx];
        const prevLvl = state.hlsPrevLevelIndex >= 0 ? hls.levels[state.hlsPrevLevelIndex] : null;
        const reason = state.pendingSwitchReason || 'abr';
        const prevDesc = prevLvl ? formatRungShort(prevLvl, state.hlsPrevLevelIndex) : 'init';
        const nextDesc = nextLvl ? formatRungShort(nextLvl, nextIdx) : `L${nextIdx}`;
        const resStr = nextLvl && nextLvl.width && nextLvl.height ? `${nextLvl.width}x${nextLvl.height}` : '—';
        const kbpsStr = nextLvl?.bitrate ? `${Math.round(nextLvl.bitrate / 1000)} kbps` : '—';

        state.hlsPrevLevelIndex = nextIdx;
        state.activeQualityValue = String(nextIdx);
        state.pendingSwitchReason = state.selectedQualityValue === '-1' ? 'abr' : 'manual';

        logEvent(
          'ok',
          `LEVEL_SWITCHED [${reason}] ${prevDesc} -> ${nextDesc} (${resStr}, ${kbpsStr})`,
          'abr',
        );
        updateQualityUi();
      });

      hls.on(window.Hls.Events.FRAG_LOADING, (_evt, data) => {
        const frag = data.frag || {};
        const lvl = hls.levels[frag.level];
        const rung = formatRungShort(lvl, frag.level);
        const sn = frag.sn ?? '?';
        const filename = extractFragFilename(frag);
        logEvent('info', `FRAG_LOADING ${rung} sn=${sn} (${filename})`, 'network');
      });

      hls.on(window.Hls.Events.FRAG_BUFFERED, (_evt, data) => {
        const frag = data.frag || {};
        const stats = data.stats || frag.stats || {};
        const bytes = stats.total || stats.loaded || 0;
        const loading = stats.loading || {};
        const startMs = loading.start ?? stats.trequest ?? 0;
        const endMs = loading.end ?? stats.tload ?? 0;
        const latencyMs = endMs > startMs ? Math.max(1, Math.round(endMs - startMs)) : 0;
        const throughputBps = (bytes > 0 && latencyMs > 0)
          ? (bytes * 8 * 1000) / latencyMs
          : (hls.bandwidthEstimate || 0);
        const updatedEwmaBps = throughputBps > 0
          ? persistBandwidthBps(throughputBps)
          : getInitialBandwidthBps();
        const bufferedAhead = getBufferedAheadSeconds(dom.videoPlayer);
        const lvl = hls.levels[frag.level];
        const rung = formatRungShort(lvl, frag.level);
        const sn = frag.sn ?? '?';
        const kb = (bytes / 1024).toFixed(1);
        const tpMbps = throughputBps > 0 ? `${(throughputBps / 1_000_000).toFixed(2)} Mbps` : '—';
        const ewmaMbps = `${(updatedEwmaBps / 1_000_000).toFixed(2)} Mbps`;

        logEvent(
          'ok',
          `FRAG_BUFFERED ${rung} sn=${sn} (${kb} KB in ${latencyMs}ms, tp=${tpMbps}, ewma=${ewmaMbps}, buf=${bufferedAhead.toFixed(1)}s)`,
          'network',
        );
        updateQualityUi();
      });

      hls.on(window.Hls.Events.BUFFER_FLUSHING, (_evt, data) => {
        const start = Number.isFinite(data.startOffset) ? data.startOffset.toFixed(1) : '?';
        const end = Number.isFinite(data.endOffset) ? data.endOffset.toFixed(1) : '?';
        logEvent('info', `BUFFER_FLUSHING ${data.type || 'media'} [${start}s..${end}s]`, 'abr');
      });

      hls.on(window.Hls.Events.ERROR, (_evt, data) => {
        const code = data.response?.code ? ` HTTP ${data.response.code}` : '';
        if (data.fatal) {
          logEvent('err', `hls.js fatal ERROR (${data.type}): ${data.details}${code}`, 'error');
        } else {
          logEvent('warn', `hls.js ERROR (${data.type}): ${data.details}${code}`, 'error');
        }
      });

      hls.loadSource(streamUrl);
      hls.attachMedia(dom.videoPlayer);
      return;
    }

    if (dom.videoPlayer.canPlayType('application/vnd.apple.mpegurl')) {
      dom.telEngine.textContent = 'Safari native HLS';
      dom.videoPlayer.src = streamUrl;
      dom.qualityHud.classList.remove('hidden');
      updateQualityUi();
      logEvent('ok', `Attached native HLS stream: ${streamUrl}`, 'abr');
      return;
    }

    dom.telEngine.textContent = 'Unsupported';
    logEvent('err', 'Neither hls.js nor native HLS playback is supported in this browser.', 'error');
  }

  function populateHlsQualitySelector(levels) {
    const options = levels.map((lvl, idx) => ({
      value: String(idx),
      shortLabel: formatRungShort(lvl, idx),
      label: lvl.height
        ? `${lvl.height}p — ${formatBitrate(lvl.bitrate)}`
        : `Level ${idx} — ${formatBitrate(lvl.bitrate)}`,
      height: Number(lvl.height) || 0,
      bitrate: Number(lvl.bitrate) || 0,
    }));

    dom.qualitySelect.replaceChildren(new Option('Auto (ABR)', '-1'));
    options.forEach((opt) => {
      dom.qualitySelect.appendChild(new Option(opt.label, opt.value));
    });
    state.selectedQualityValue = '-1';
    dom.qualitySelect.value = '-1';
    dom.qualitySelect.disabled = levels.length === 0;

    state.qualityOptions = options;
    renderQualityPills(options);
  }

  async function attachShakaDash(mpdUrl) {
    if (!window.shaka || !window.shaka.Player) {
      dom.telEngine.textContent = 'Shaka missing';
      logEvent('err', 'shaka-player script is not loaded.', 'error');
      return;
    }

    window.shaka.polyfill.installAll();
    if (!window.shaka.Player.isBrowserSupported()) {
      dom.telEngine.textContent = 'Unsupported';
      logEvent('err', 'Shaka Player is not supported in this browser.', 'error');
      return;
    }

    const initialBandwidthBps = getInitialBandwidthBps();
    const player = new window.shaka.Player();
    await player.attach(dom.videoPlayer);
    player.configure({
      streaming: {
        bufferingGoal: 18,
        rebufferingGoal: 2,
        bufferBehind: 30,
      },
      abr: {
        enabled: true,
        defaultBandwidthEstimate: initialBandwidthBps,
        switchInterval: 4,
      },
    });
    state.shaka = player;
    state.pendingSwitchReason = 'initial';
    state.shakaPrevTrackId = null;
    dom.telEngine.textContent = 'shaka-player (DASH)';
    dom.qualityHud.classList.remove('hidden');

    if (state.authToken && isApiOriginUrl(mpdUrl)) {
      player.getNetworkingEngine().registerRequestFilter((_type, request) => {
        const uri = request.uris?.[0];
        if (!uri || isApiOriginUrl(uri)) {
          request.headers.Authorization = `Bearer ${state.authToken}`;
        }
      });
    }

    player.addEventListener('error', (event) => {
      const detail = event.detail || event;
      logEvent('err', `Shaka error code ${detail.code ?? '?'}: ${detail.message || 'playback error'}`, 'error');
    });

    player.addEventListener('buffering', (event) => {
      const isBuffering = Boolean(event.buffering);
      const buf = getBufferedAheadSeconds(dom.videoPlayer);
      if (!isBuffering) {
        const stats = player.getStats();
        if (Number.isFinite(stats.estimatedBandwidth) && stats.estimatedBandwidth > 0) {
          persistBandwidthBps(stats.estimatedBandwidth);
        }
      }
      logEvent(
        isBuffering ? 'warn' : 'ok',
        `Shaka buffering=${isBuffering} (buf=${buf.toFixed(1)}s)`,
        'network',
      );
      updateQualityUi();
    });

    player.addEventListener('adaptation', () => {
      const active = player.getVariantTracks().find((t) => t.active);
      if (active) {
        const reason = state.pendingSwitchReason || 'abr';
        const stats = player.getStats();
        if (Number.isFinite(stats.estimatedBandwidth) && stats.estimatedBandwidth > 0) {
          persistBandwidthBps(stats.estimatedBandwidth);
        }
        state.activeQualityValue = String(active.id);
        state.shakaPrevTrackId = active.id;
        state.pendingSwitchReason = state.selectedQualityValue === '-1' ? 'abr' : 'manual';
        logEvent(
          'info',
          `DASH adaptation [${reason}] -> ${formatRungShort(active, active.id)} (${active.width}x${active.height}, ${formatBitrate(active.bandwidth)})`,
          'abr',
        );
        updateQualityUi();
      }
    });

    try {
      await player.load(mpdUrl);
      const tracks = player.getVariantTracks();
      populateShakaQualitySelector(tracks);
      const active = tracks.find((t) => t.active);
      if (active) {
        state.activeQualityValue = String(active.id);
      }
      logEvent(
        'ok',
        `Loaded DASH MPD (${tracks.length} tracks; initial bw=${formatBitrate(initialBandwidthBps)})`,
        'abr',
      );
      updateQualityUi();
    } catch (err) {
      logEvent('err', `Failed to load DASH MPD: ${err.message || err.code}`, 'error');
    }
  }

  function populateShakaQualitySelector(tracks) {
    const options = tracks.map((track) => ({
      value: String(track.id),
      shortLabel: formatRungShort(track, track.id),
      label: track.height
        ? `${track.height}p — ${formatBitrate(track.bandwidth)}`
        : `Track ${track.id} — ${formatBitrate(track.bandwidth)}`,
      height: Number(track.height) || 0,
      bitrate: Number(track.bandwidth) || 0,
    }));

    dom.qualitySelect.replaceChildren(new Option('Auto (ABR)', '-1'));
    options.forEach((opt) => {
      dom.qualitySelect.appendChild(new Option(opt.label, opt.value));
    });
    state.selectedQualityValue = '-1';
    dom.qualitySelect.value = '-1';
    dom.qualitySelect.disabled = tracks.length === 0;

    state.qualityOptions = options;
    renderQualityPills(options);
  }

  function renderQualityPills(options) {
    if (!dom.qualityPills) return;
    if (!options || options.length === 0) {
      dom.qualityPills.replaceChildren();
      return;
    }

    const sorted = [...options].sort((a, b) => (b.height - a.height) || (b.bitrate - a.bitrate));
    const fragment = document.createDocumentFragment();

    const autoBtn = el('button', 'quality-pill', 'Auto');
    autoBtn.type = 'button';
    autoBtn.dataset.qualityValue = '-1';
    autoBtn.addEventListener('click', () => applyQualitySelection('-1'));
    fragment.appendChild(autoBtn);

    for (const opt of sorted) {
      const btn = el('button', 'quality-pill', opt.shortLabel);
      btn.type = 'button';
      btn.dataset.qualityValue = opt.value;
      btn.title = opt.label;
      btn.addEventListener('click', () => applyQualitySelection(opt.value));
      fragment.appendChild(btn);
    }

    dom.qualityPills.replaceChildren(fragment);
    updateQualityUi();
  }

  function applyQualitySelection(val) {
    const normalizedVal = String(val);
    state.selectedQualityValue = normalizedVal;
    dom.qualitySelect.value = normalizedVal;

    if (state.hls) {
      const level = Number.parseInt(normalizedVal, 10);
      if (Number.isNaN(level) || level === -1) {
        state.pendingSwitchReason = 'abr';
        state.hls.currentLevel = -1;
        state.hls.nextLevel = -1;
        logEvent('info', '[ABR] Switched to Auto (ABR)', 'abr');
      } else {
        const lvl = state.hls.levels[level];
        const rungLabel = formatRungShort(lvl, level);
        state.pendingSwitchReason = 'manual';
        state.hls.currentLevel = level;
        state.hls.nextLevel = level;
        logEvent('info', `[ABR] Manual switch -> ${rungLabel}`, 'abr');
      }
    } else if (state.shaka) {
      if (normalizedVal === '-1') {
        state.pendingSwitchReason = 'abr';
        state.shaka.configure({ abr: { enabled: true } });
        logEvent('info', '[ABR] Switched to Auto (ABR)', 'abr');
      } else {
        const trackId = Number.parseInt(normalizedVal, 10);
        const track = state.shaka.getVariantTracks().find((t) => t.id === trackId);
        if (track) {
          state.pendingSwitchReason = 'manual';
          state.shaka.configure({ abr: { enabled: false } });
          state.shaka.selectVariantTrack(track, true);
          state.activeQualityValue = String(track.id);
          logEvent('info', `[ABR] Manual switch -> ${formatRungShort(track, track.id)}`, 'abr');
        }
      }
    }

    updateQualityUi();
  }

  function handleQualitySelectionChange() {
    applyQualitySelection(dom.qualitySelect.value);
  }

  function getActiveStreamMetrics() {
    const isAuto = state.selectedQualityValue === '-1';
    let activeValue = state.activeQualityValue;
    let height = 0;
    let bitrate = 0;

    if (state.hls) {
      const idx = state.hls.currentLevel >= 0 ? state.hls.currentLevel : state.hls.loadLevel;
      if (idx >= 0) {
        activeValue = String(idx);
        const lvl = state.hls.levels[idx];
        if (lvl) {
          height = Number(lvl.height) || 0;
          bitrate = Number(lvl.bitrate) || 0;
        }
      }
    } else if (state.shaka) {
      const active = state.shaka.getVariantTracks().find((t) => t.active);
      if (active) {
        activeValue = String(active.id);
        height = Number(active.height) || 0;
        bitrate = Number(active.bandwidth) || 0;
      }
    }

    if (!height && dom.videoPlayer?.videoHeight) {
      height = dom.videoPlayer.videoHeight;
    }

    return { isAuto, activeValue, height, bitrate };
  }

  function updateQualityUi() {
    const { isAuto, activeValue, height, bitrate } = getActiveStreamMetrics();

    if (dom.qualitySelect && dom.qualitySelect.options.length > 0) {
      const autoOption = dom.qualitySelect.options[0];
      if (autoOption && autoOption.value === '-1') {
        autoOption.textContent = height > 0 ? `Auto (${height}p)` : 'Auto (ABR)';
      }
    }

    if (dom.qualityPills) {
      const buttons = dom.qualityPills.querySelectorAll('.quality-pill');
      buttons.forEach((btn) => {
        const val = btn.dataset.qualityValue;
        btn.classList.toggle('is-selected', val === state.selectedQualityValue);
        btn.classList.toggle('is-active', activeValue !== null && val === activeValue);
      });
    }

    if (dom.qualityHud && !dom.qualityHud.classList.contains('hidden')) {
      const resLabel = height > 0 ? `${height}p` : 'ABR';
      const modeLabel = isAuto ? 'Auto' : 'Manual';
      const bufferedAhead = getBufferedAheadSeconds(dom.videoPlayer);
      const brLabel = bitrate > 0 ? formatBitrate(bitrate) : '—';
      dom.qualityHudPrimary.textContent = `${resLabel} · ${modeLabel}`;
      dom.qualityHudSecondary.textContent = `${brLabel} · Buf ${bufferedAhead.toFixed(1)}s`;
    }
  }

  function updateTelemetry() {
    const v = dom.videoPlayer;
    if (!v || (!state.selectedVideo && !state.customStreamUrl)) return;

    if (v.videoWidth && v.videoHeight) {
      dom.telResolution.textContent = `${v.videoWidth}x${v.videoHeight}`;
    } else {
      dom.telResolution.textContent = '—';
    }

    const bufferedAhead = getBufferedAheadSeconds(v);
    dom.telBuffer.textContent = `${bufferedAhead.toFixed(2)} s`;

    if (typeof v.getVideoPlaybackQuality === 'function') {
      const q = v.getVideoPlaybackQuality();
      dom.telFrames.textContent = `${q.droppedVideoFrames} / ${q.totalVideoFrames}`;
    }

    if (state.hls) {
      const idx = state.hls.currentLevel >= 0 ? state.hls.currentLevel : state.hls.loadLevel;
      const lvl = state.hls.levels[idx];
      const bw = state.hls.bandwidthEstimate;
      const lvlStr = lvl ? formatBitrate(lvl.bitrate) : '—';
      const bwStr = bw ? ` (est ${formatBitrate(bw)})` : '';
      dom.telBitrate.textContent = `${lvlStr}${bwStr}`;
    } else if (state.shaka) {
      const stats = state.shaka.getStats();
      dom.telBitrate.textContent = `${formatBitrate(stats.streamBandwidth)} (est ${formatBitrate(stats.estimatedBandwidth)})`;
      const now = Date.now();
      if (
        Number.isFinite(stats.estimatedBandwidth)
        && stats.estimatedBandwidth > 0
        && now - state.lastShakaBandwidthPersistedAt > 4000
      ) {
        state.lastShakaBandwidthPersistedAt = now;
        persistBandwidthBps(stats.estimatedBandwidth);
      }
    } else {
      dom.telBitrate.textContent = '—';
    }

    updateQualityUi();
  }

  // ---------------- Upload & Ingestion ----------------

  function setSelectedFile(file) {
    state.upload.file = file || null;
    if (file) {
      dom.selectedFileLabel.textContent = `${file.name} (${formatBytes(file.size)})`;
      dom.startUploadBtn.disabled = false;
      updateUploadProgress(0, file.size, 'Ready to upload');
    } else {
      dom.selectedFileLabel.textContent = 'No file selected';
      dom.startUploadBtn.disabled = true;
      updateUploadProgress(0, 0, 'Idle');
    }
  }

  function updateUploadProgress(offset, total, stageText) {
    state.upload.offset = offset;
    state.upload.totalBytes = total;
    const pct = total > 0 ? Math.min(100, Math.round((offset / total) * 100)) : 0;
    dom.uploadStageLabel.textContent = stageText;
    dom.uploadBytesLabel.textContent = `${formatBytes(offset)} / ${formatBytes(total)} (${pct}%)`;
    dom.uploadProgressBar.style.width = `${pct}%`;
  }

  function updateTranscodeProgress(stageText, pct) {
    const safePct = Math.max(0, Math.min(100, Math.round(pct || 0)));
    dom.transcodeStageLabel.textContent = `Transcode Pipeline: ${stageText}`;
    dom.transcodePctLabel.textContent = `${safePct}%`;
    dom.transcodeProgressBar.style.width = `${safePct}%`;
  }

  function updateUploadButtons() {
    const u = state.upload;
    const mode = dom.uploadModeSelect.value;
    dom.startUploadBtn.disabled = !u.file || u.inFlight || Boolean(u.uploadId && u.paused);
    dom.pauseUploadBtn.disabled = mode !== 'tus' || !u.inFlight;
    dom.resumeUploadBtn.disabled = mode !== 'tus' || u.inFlight || !u.uploadId || !u.paused;
  }

  async function probeTusOptions() {
    try {
      const res = await apiFetch('/v1/videos', { method: 'OPTIONS' });
      const tusVer = res.headers.get('tus-version') || '—';
      const tusExt = res.headers.get('tus-extension') || '—';
      const tusMax = res.headers.get('tus-max-size') || '—';
      logEvent('ok', `OPTIONS /v1/videos -> ${res.status} (tus-version=${tusVer}, ext=${tusExt}, max=${tusMax})`);
    } catch (err) {
      logEvent('err', `OPTIONS /v1/videos failed: ${err.message}`);
    }
  }

  async function startUpload() {
    const file = state.upload.file;
    if (!file) return;

    stopTranscodePolling();
    updateTranscodeProgress('waiting for upload', 0);

    const payload = { filename: file.name };
    const title = dom.uploadTitleInput.value.trim();
    const webhook = dom.uploadWebhookInput.value.trim();
    if (title) payload.title = title;
    if (webhook) payload.webhook_url = webhook;

    const mode = dom.uploadModeSelect.value;
    state.upload.paused = false;
    state.upload.inFlight = true;
    updateUploadButtons();

    try {
      updateUploadProgress(0, file.size, 'Creating video session (POST /v1/videos)…');
      const createRes = await apiFetch('/v1/videos', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Tus-Resumable': TUS_VERSION,
          'Upload-Length': String(file.size),
        },
        body: JSON.stringify(payload),
      });

      if (!createRes.ok) {
        const msg = await safeReadErrorMessage(createRes);
        throw new Error(`POST /v1/videos -> ${createRes.status}: ${msg}`);
      }

      const created = await createRes.json();
      state.upload.videoId = created.video_id;
      state.upload.uploadId = created.upload_id;
      state.upload.uploadUrl = created.upload_url || `/v1/uploads/${created.upload_id}`;
      state.upload.offset = 0;
      state.upload.totalBytes = file.size;

      logEvent('ok', `Created video ${created.video_id} (upload ${created.upload_id}, method=${mode})`);

      if (mode === 'put') {
        await uploadViaSinglePut(state.upload.uploadUrl, file, created.video_id);
      } else {
        await runTusChunkLoop();
      }
    } catch (err) {
      if (err.name === 'AbortError' || state.upload.paused) {
        updateUploadProgress(state.upload.offset, file.size, 'Paused');
        logEvent('warn', `Upload paused at offset ${state.upload.offset} bytes`);
      } else {
        updateUploadProgress(state.upload.offset, file.size, `Error: ${err.message}`);
        logEvent('err', `Upload failed: ${err.message}`);
      }
      state.upload.inFlight = false;
      updateUploadButtons();
    }
  }

  function uploadViaSinglePut(uploadUrl, file, videoId) {
    return new Promise((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      state.upload.xhr = xhr;
      xhr.open('PUT', apiUrl(uploadUrl), true);
      xhr.setRequestHeader('Content-Type', file.type || 'application/octet-stream');
      if (state.authToken) {
        xhr.setRequestHeader('Authorization', `Bearer ${state.authToken}`);
      }

      xhr.upload.onprogress = (evt) => {
        if (evt.lengthComputable) {
          updateUploadProgress(evt.loaded, evt.total, 'PUT streaming upload…');
        }
      };

      xhr.onload = () => {
        state.upload.xhr = null;
        state.upload.inFlight = false;
        if (xhr.status >= 200 && xhr.status < 300) {
          updateUploadProgress(file.size, file.size, 'Upload complete (queued)');
          logEvent('ok', `PUT ${uploadUrl} -> ${xhr.status} OK`);
          updateUploadButtons();
          beginTranscodeTracking(videoId);
          resolve();
        } else {
          reject(new Error(`PUT ${uploadUrl} -> ${xhr.status}: ${xhr.responseText}`));
        }
      };

      xhr.onerror = () => {
        state.upload.xhr = null;
        reject(new Error('Network error during PUT upload'));
      };

      xhr.onabort = () => {
        state.upload.xhr = null;
        const err = new Error('PUT aborted');
        err.name = 'AbortError';
        reject(err);
      };

      xhr.send(file);
    });
  }

  async function runTusChunkLoop() {
    const file = state.upload.file;
    const chunkSize = Number.parseInt(dom.chunkSizeSelect.value, 10) || 8388608;

    do {
      if (state.upload.paused) {
        state.upload.inFlight = false;
        updateUploadProgress(state.upload.offset, file.size, 'Paused');
        updateUploadButtons();
        return;
      }

      const start = state.upload.offset;
      const end = Math.min(start + chunkSize, file.size);
      const chunk = file.slice(start, end);
      const controller = new AbortController();
      state.upload.abortController = controller;

      updateUploadProgress(start, file.size, `PATCH tus chunk (${formatBytes(end - start)})…`);

      const patchRes = await apiFetch(state.upload.uploadUrl, {
        method: 'PATCH',
        headers: {
          'Tus-Resumable': TUS_VERSION,
          'Content-Type': 'application/offset+octet-stream',
          'Upload-Offset': String(start),
        },
        body: chunk,
        signal: controller.signal,
      });

      state.upload.abortController = null;

      if (patchRes.status === 409) {
        const serverOffset = Number.parseInt(patchRes.headers.get('upload-offset') || '', 10);
        if (Number.isFinite(serverOffset) && serverOffset !== start) {
          logEvent('warn', `PATCH 409 Conflict — recovering server offset ${serverOffset}`);
          state.upload.offset = serverOffset;
          continue;
        }
        throw new Error('PATCH 409 Conflict without valid Upload-Offset');
      }

      if (patchRes.status !== 204 && !patchRes.ok) {
        const msg = await safeReadErrorMessage(patchRes);
        throw new Error(`PATCH ${state.upload.uploadUrl} -> ${patchRes.status}: ${msg}`);
      }

      const nextHeader = patchRes.headers.get('upload-offset');
      const nextOffset = nextHeader !== null ? Number.parseInt(nextHeader, 10) : end;
      state.upload.offset = Number.isFinite(nextOffset) ? nextOffset : end;

      updateUploadProgress(
        state.upload.offset,
        file.size,
        state.upload.offset >= file.size ? 'Upload complete (queued)' : 'Uploading tus chunks…',
      );
      logEvent('info', `PATCH ${state.upload.uploadUrl} -> ${patchRes.status} (offset=${state.upload.offset}/${file.size})`);
    } while (state.upload.offset < file.size);

    state.upload.inFlight = false;
    state.upload.paused = false;
    updateUploadButtons();
    logEvent('ok', `tus upload finished for video ${state.upload.videoId}`);
    beginTranscodeTracking(state.upload.videoId);
  }

  function pauseUpload() {
    if (!state.upload.inFlight) return;
    state.upload.paused = true;
    if (state.upload.abortController) {
      state.upload.abortController.abort();
    }
    updateUploadButtons();
  }

  async function resumeUpload() {
    if (!state.upload.uploadUrl || !state.upload.file) return;
    state.upload.paused = false;
    state.upload.inFlight = true;
    updateUploadButtons();

    try {
      const headRes = await apiFetch(state.upload.uploadUrl, {
        method: 'HEAD',
        headers: { 'Tus-Resumable': TUS_VERSION },
      });
      if (!headRes.ok) {
        const msg = await safeReadErrorMessage(headRes);
        throw new Error(`HEAD ${state.upload.uploadUrl} -> ${headRes.status}: ${msg}`);
      }
      const offsetHdr = Number.parseInt(headRes.headers.get('upload-offset') || '0', 10);
      const lenHdr = Number.parseInt(headRes.headers.get('upload-length') || String(state.upload.file.size), 10);
      state.upload.offset = Number.isFinite(offsetHdr) ? offsetHdr : 0;
      updateUploadProgress(state.upload.offset, lenHdr, 'Resuming from HEAD offset…');
      logEvent('ok', `HEAD ${state.upload.uploadUrl} -> offset=${state.upload.offset}/${lenHdr}`);

      if (state.upload.offset >= state.upload.file.size) {
        state.upload.inFlight = false;
        updateUploadButtons();
        beginTranscodeTracking(state.upload.videoId);
        return;
      }

      await runTusChunkLoop();
    } catch (err) {
      state.upload.inFlight = false;
      state.upload.paused = true;
      updateUploadButtons();
      logEvent('err', `Resume failed: ${err.message}`);
    }
  }

  function resetUploadTester() {
    if (state.upload.abortController) {
      state.upload.abortController.abort();
    }
    if (state.upload.xhr) {
      state.upload.xhr.abort();
    }
    stopTranscodePolling();
    state.upload = {
      file: null,
      videoId: null,
      uploadId: null,
      uploadUrl: null,
      offset: 0,
      totalBytes: 0,
      paused: false,
      inFlight: false,
      abortController: null,
      xhr: null,
    };
    dom.fileInput.value = '';
    setSelectedFile(null);
    updateTranscodeProgress('—', 0);
    updateUploadButtons();
  }

  function stopTranscodePolling() {
    if (state.transcodePollTimer) {
      clearTimeout(state.transcodePollTimer);
      state.transcodePollTimer = null;
    }
  }

  function beginTranscodeTracking(videoId) {
    stopTranscodePolling();
    if (!videoId) return;

    const tick = async () => {
      try {
        const [streamRes, metaRes] = await Promise.all([
          apiFetch(`/streams/${encodeURIComponent(videoId)}/master.m3u8`),
          apiFetch(`/v1/videos/${encodeURIComponent(videoId)}`),
        ]);

        if (streamRes.status === 202) {
          const accepted = await streamRes.json().catch(() => ({}));
          const retryAfter = streamRes.headers.get('retry-after') || '2';
          const pct = accepted.progress_pct ?? 0;
          updateTranscodeProgress(`${accepted.status || 'processing'} (202 Retry-After: ${retryAfter}s)`, pct);
          logEvent('info', `GET /streams/${videoId}/master.m3u8 -> 202 (${accepted.status}, ${pct}%)`);
        }

        if (metaRes.ok) {
          const video = await metaRes.json();
          if (video.status === 'ready') {
            updateTranscodeProgress('ready', 100);
            logEvent('ok', `Video ${videoId} is READY — loading player`);
            await pollSystemState(false);
            await selectVideo(videoId);
            return;
          }
          if (video.status === 'failed') {
            updateTranscodeProgress(`failed: ${video.error_message || 'unknown error'}`, video.progress_pct);
            logEvent('err', `Video ${videoId} transcode FAILED: ${video.error_message || 'unknown'}`);
            await pollSystemState(false);
            return;
          }
          updateTranscodeProgress(video.status, video.progress_pct);
        } else if (metaRes.status === 404) {
          updateTranscodeProgress('deleted / cancelled', 0);
          return;
        }
      } catch (err) {
        logEvent('warn', `Transcode poll error: ${err.message}`);
      }

      state.transcodePollTimer = setTimeout(tick, 1500);
    };

    tick();
  }

  // ---------------- HTTP Protocol & 206 Range Probe Console ----------------

  async function probeEndpoint(path, { rangeHeader = null, label = path } = {}) {
    const url = apiUrl(path);
    dom.probeUrl.textContent = url;
    try {
      const headers = rangeHeader ? { Range: rangeHeader } : {};
      const res = await fetch(url, { headers: authHeaders(headers) });
      dom.probeStatus.textContent = `${res.status} ${res.statusText}`;
      dom.probeCtype.textContent = res.headers.get('content-type') || '—';
      dom.probeCrange.textContent = res.headers.get('content-range') || '—';
      dom.probeCache.textContent = res.headers.get('cache-control') || '—';

      const clen = res.headers.get('content-length') || '—';
      const retry = res.headers.get('retry-after');
      dom.probeClen.textContent = retry ? `${clen} (Retry-After: ${retry}s)` : clen;

      const ctype = (res.headers.get('content-type') || '').toLowerCase();
      if (
        ctype.includes('mpegurl')
        || ctype.includes('dash+xml')
        || ctype.includes('json')
        || ctype.startsWith('text/')
      ) {
        const text = await res.text();
        dom.probePreview.textContent = text || '(empty body)';
      } else {
        const buf = new Uint8Array(await res.arrayBuffer());
        dom.probePreview.textContent = formatBinaryPreview(buf);
      }

      const logLevel = res.ok || res.status === 206 ? 'ok' : res.status === 202 ? 'info' : 'warn';
      logEvent(logLevel, `${label} -> HTTP ${res.status}${rangeHeader ? ` [${rangeHeader}]` : ''}`, 'network');
    } catch (err) {
      dom.probeStatus.textContent = 'Network Error';
      dom.probePreview.textContent = err.message;
      logEvent('err', `${label} failed: ${err.message}`, 'error');
    }
  }

  function formatBinaryPreview(bytes) {
    if (!bytes.length) return '(0 bytes)';
    const slice = bytes.subarray(0, 128);
    const lines = [];
    for (let i = 0; i < slice.length; i += 16) {
      const row = slice.subarray(i, i + 16);
      const hex = Array.from(row, (b) => b.toString(16).padStart(2, '0')).join(' ');
      const ascii = Array.from(row, (b) => (b >= 32 && b <= 126 ? String.fromCharCode(b) : '.')).join('');
      lines.push(`${i.toString(16).padStart(4, '0')}  ${hex.padEnd(47, ' ')}  ${ascii}`);
    }
    if (bytes.length > slice.length) {
      lines.push(`... (${bytes.length} bytes received total)`);
    }
    return lines.join('\n');
  }

  async function resolveFirstSegmentTarget(kind) {
    const video = state.selectedVideo;
    if (!video) return null;

    // Derive media playlist directory from renditions or master.m3u8.
    let playlistRel = video.renditions?.[0]?.playlist_key
      ? video.renditions[0].playlist_key.replace(/^videos\/[^/]+\/cmaf\//, '')
      : null;

    if (!playlistRel) {
      const masterRes = await apiFetch(video.hls_url);
      if (masterRes.ok) {
        const masterText = await masterRes.text();
        const variantLine = masterText
          .split(/\r?\n/)
          .map((l) => l.trim())
          .find((l) => l && !l.startsWith('#'));
        if (variantLine) {
          playlistRel = variantLine.replace(/^https?:\/\/[^/]+\/streams\/[^/]+\//, '');
        }
      }
    }

    const fallbackDir = 'v_360p';
    const relDir = playlistRel && playlistRel.includes('/')
      ? playlistRel.slice(0, playlistRel.lastIndexOf('/'))
      : fallbackDir;

    if (playlistRel && !/^https?:\/\//i.test(playlistRel)) {
      const mediaRes = await apiFetch(`/streams/${encodeURIComponent(video.id)}/${playlistRel}`);
      if (mediaRes.ok) {
        const mediaText = await mediaRes.text();
        if (kind === 'init') {
          const mapMatch = mediaText.match(/#EXT-X-MAP:URI="([^"]+)"/);
          if (mapMatch) {
            const uri = mapMatch[1];
            return /^https?:\/\//i.test(uri)
              ? uri
              : `/streams/${encodeURIComponent(video.id)}/${relDir}/${uri.replace(/^\.\//, '')}`;
          }
        } else {
          const segLine = mediaText
            .split(/\r?\n/)
            .map((l) => l.trim())
            .find((l) => l && !l.startsWith('#'));
          if (segLine) {
            return /^https?:\/\//i.test(segLine)
              ? segLine
              : `/streams/${encodeURIComponent(video.id)}/${relDir}/${segLine.replace(/^\.\//, '')}`;
          }
        }
      }
    }

    const leaf = kind === 'init' ? 'init.mp4' : 'seg_00001.m4s';
    return `/streams/${encodeURIComponent(video.id)}/${relDir}/${leaf}`;
  }

  async function safeReadErrorMessage(res) {
    try {
      const text = await res.text();
      if (!text) return res.statusText || 'empty response';
      try {
        const json = JSON.parse(text);
        return json.message || json.error || text;
      } catch {
        return text;
      }
    } catch {
      return res.statusText || 'unknown error';
    }
  }

  function startAutoPolling() {
    if (state.pollTimer) {
      clearInterval(state.pollTimer);
      state.pollTimer = null;
    }
    if (state.autoRefresh) {
      state.pollTimer = setInterval(() => pollSystemState(false), 2000);
    }
  }

  function startServerLogsPolling() {
    if (state.serverLogsPollTimer) {
      clearInterval(state.serverLogsPollTimer);
      state.serverLogsPollTimer = null;
    }
    if (state.serverLogsAutoPoll) {
      fetchServerLogs(false);
      state.serverLogsPollTimer = setInterval(() => fetchServerLogs(false), 2500);
    }
  }

  function setLogFilter(filter) {
    state.logFilter = filter;
    if (dom.logFilterPills) {
      const pills = dom.logFilterPills.querySelectorAll('.filter-pill');
      pills.forEach((btn) => {
        btn.classList.toggle('active', btn.dataset.logFilter === filter);
      });
    }
    renderDiagnosticsLogs();
  }

  function bindEvents() {
    dom.applyConfigBtn.addEventListener('click', () => {
      state.apiBase = normalizeBaseUrl(dom.apiBaseInput.value);
      dom.apiBaseInput.value = state.apiBase;
      state.authToken = dom.authTokenInput.value.trim();
      logEvent('info', `API Base set to ${state.apiBase}`, 'general');
      pollSystemState(true);
      if (state.serverLogsAutoPoll) {
        fetchServerLogs(false);
      }
    });

    dom.autoRefreshToggle.addEventListener('change', () => {
      state.autoRefresh = dom.autoRefreshToggle.checked;
      startAutoPolling();
    });

    dom.refreshNowBtn.addEventListener('click', () => pollSystemState(true));
    dom.probeTusOptionsBtn.addEventListener('click', probeTusOptions);

    // Dropzone & file selection
    dom.dropzone.addEventListener('click', () => dom.fileInput.click());
    dom.dropzone.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        dom.fileInput.click();
      }
    });
    dom.dropzone.addEventListener('dragover', (e) => {
      e.preventDefault();
      dom.dropzone.classList.add('drag-over');
    });
    dom.dropzone.addEventListener('dragleave', () => {
      dom.dropzone.classList.remove('drag-over');
    });
    dom.dropzone.addEventListener('drop', (e) => {
      e.preventDefault();
      dom.dropzone.classList.remove('drag-over');
      if (e.dataTransfer?.files?.length) {
        setSelectedFile(e.dataTransfer.files[0]);
      }
    });
    dom.fileInput.addEventListener('change', () => {
      if (dom.fileInput.files?.length) {
        setSelectedFile(dom.fileInput.files[0]);
      }
    });

    dom.uploadModeSelect.addEventListener('change', () => {
      dom.chunkSizeField.style.display = dom.uploadModeSelect.value === 'tus' ? '' : 'none';
      updateUploadButtons();
    });

    dom.startUploadBtn.addEventListener('click', startUpload);
    dom.pauseUploadBtn.addEventListener('click', pauseUpload);
    dom.resumeUploadBtn.addEventListener('click', resumeUpload);
    dom.resetUploadBtn.addEventListener('click', resetUploadTester);

    // Selected video quick links
    dom.selectedCopyWatchBtn.addEventListener('click', () => {
      if (state.selectedVideo) copyWatchLink(state.selectedVideo);
    });
    dom.selectedOpenWatchBtn.addEventListener('click', () => {
      if (state.selectedVideo) openWatchTab(state.selectedVideo.id);
    });
    dom.selectedCopyHlsBtn.addEventListener('click', () => {
      if (state.selectedVideo) copyUrlToClipboard(state.selectedVideo.hls_url, 'HLS URL');
    });
    dom.selectedCopyDashBtn.addEventListener('click', () => {
      if (state.selectedVideo?.dash_url) copyUrlToClipboard(state.selectedVideo.dash_url, 'DASH URL');
    });

    // Custom stream URL player
    dom.playCustomUrlBtn.addEventListener('click', () => {
      playCustomStreamUrl(dom.customStreamUrl.value);
    });
    dom.customStreamUrl.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        e.preventDefault();
        playCustomStreamUrl(dom.customStreamUrl.value);
      }
    });

    // Player & profile filters
    dom.protoHlsBtn.addEventListener('click', () => {
      state.protocol = 'hls';
      loadActiveStream();
    });
    dom.protoDashBtn.addEventListener('click', () => {
      if (state.customStreamUrl || state.selectedVideo?.has_dash) {
        state.protocol = 'dash';
        loadActiveStream();
      }
    });
    dom.reloadPlayerBtn.addEventListener('click', loadActiveStream);
    dom.qualitySelect.addEventListener('change', handleQualitySelectionChange);

    dom.applyProfilesBtn.addEventListener('click', () => {
      state.activeProfilesFilter = dom.profilesCustomInput.value.trim();
      state.protocol = 'hls';
      loadActiveStream();
    });
    dom.testInvalidProfilesBtn.addEventListener('click', async () => {
      if (!state.selectedVideo) return;
      dom.profilesCustomInput.value = '4k';
      state.activeProfilesFilter = '4k';
      state.protocol = 'hls';
      await probeEndpoint(`${state.selectedVideo.hls_url}?profiles=4k`, {
        label: 'GET master.m3u8?profiles=4k',
      });
      await loadActiveStream();
    });

    // Protocol & Range probe buttons
    dom.probeMasterBtn.addEventListener('click', () => {
      if (!state.selectedVideo) return;
      const q = dom.profilesCustomInput.value.trim();
      const path = q
        ? `${state.selectedVideo.hls_url}?profiles=${encodeURIComponent(q)}`
        : state.selectedVideo.hls_url;
      probeEndpoint(path, { label: 'GET master.m3u8' });
    });

    dom.probeMpdBtn.addEventListener('click', () => {
      if (!state.selectedVideo) return;
      const path = state.selectedVideo.dash_url || `/streams/${state.selectedVideo.id}/manifest.mpd`;
      probeEndpoint(path, { label: 'GET manifest.mpd' });
    });

    dom.probeInitBtn.addEventListener('click', async () => {
      const target = await resolveFirstSegmentTarget('init');
      if (target) {
        await probeEndpoint(target, { rangeHeader: 'bytes=0-511', label: 'Range init.mp4' });
      }
    });

    dom.probeSegBtn.addEventListener('click', async () => {
      const target = await resolveFirstSegmentTarget('seg');
      if (target) {
        await probeEndpoint(target, { rangeHeader: 'bytes=0-511', label: 'Range seg .m4s' });
      }
    });

    // Diagnostics log controls
    dom.logFilterPills.addEventListener('click', (e) => {
      const btn = e.target.closest('.filter-pill');
      if (btn && btn.dataset.logFilter) {
        setLogFilter(btn.dataset.logFilter);
      }
    });
    dom.serverLogsAutoToggle.addEventListener('change', () => {
      state.serverLogsAutoPoll = dom.serverLogsAutoToggle.checked;
      startServerLogsPolling();
    });
    dom.refreshServerLogsBtn.addEventListener('click', () => fetchServerLogs(true));
    dom.exportLogsBtn.addEventListener('click', exportDiagnosticsJson);
    dom.clearLogBtn.addEventListener('click', () => {
      state.clientLogs = [];
      state.serverLogs = [];
      renderDiagnosticsLogs();
    });
  }

  function init() {
    cacheDom();
    dom.apiBaseInput.value = state.apiBase;
    bindEvents();
    updateUploadButtons();
    renderDiagnosticsLogs();
    pollSystemState(false);
    startAutoPolling();
    state.telemetryTimer = setInterval(updateTelemetry, 500);

    const videoId = new URLSearchParams(window.location.search).get('video');
    if (videoId && videoId.trim()) {
      selectVideo(videoId.trim(), { updateHistory: false });
    }
  }

  document.addEventListener('DOMContentLoaded', init);
})();
