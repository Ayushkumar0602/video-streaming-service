(() => {
  'use strict';

  const TUS_VERSION = '1.0.0';
  const MAX_LOG_ENTRIES = 200;

  const state = {
    apiBase: defaultApiBase(),
    authToken: '',
    autoRefresh: true,
    pollTimer: null,
    telemetryTimer: null,
    transcodePollTimer: null,
    health: null,
    videos: [],
    selectedVideo: null,
    protocol: 'hls', // 'hls' | 'dash'
    activeProfilesFilter: '',
    hls: null,
    shaka: null,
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

  function authHeaders(extra = {}) {
    const headers = { ...extra };
    if (state.authToken) {
      headers.Authorization = `Bearer ${state.authToken}`;
    }
    return headers;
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

  function logEvent(level, message) {
    const now = new Date().toLocaleTimeString('en-GB', { hour12: false });
    const row = el('div', 'log-entry');
    row.appendChild(el('span', 'log-time', now));
    row.appendChild(el('span', `log-level-${level}`, message));

    dom.eventLog.prepend(row);
    while (dom.eventLog.childElementCount > MAX_LOG_ENTRIES) {
      dom.eventLog.lastElementChild.remove();
    }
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
      'video-library-list', 'active-video-summary', 'proto-hls-btn', 'proto-dash-btn',
      'reload-player-btn', 'video-player', 'quality-select', 'profile-checkboxes',
      'profiles-custom-input', 'apply-profiles-btn', 'test-invalid-profiles-btn',
      'profiles-feedback', 'tel-engine', 'tel-resolution', 'tel-bitrate', 'tel-buffer',
      'tel-frames', 'tel-renditions', 'selected-renditions-panel', 'probe-master-btn',
      'probe-mpd-btn', 'probe-init-btn', 'probe-seg-btn', 'probe-url', 'probe-status',
      'probe-ctype', 'probe-crange', 'probe-cache', 'probe-clen', 'probe-preview',
      'clear-log-btn', 'event-log',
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

  async function copyUrlToClipboard(relOrAbs, label) {
    const full = apiUrl(relOrAbs);
    try {
      await navigator.clipboard.writeText(full);
      logEvent('ok', `Copied ${label}: ${full}`);
    } catch {
      logEvent('info', `${label}: ${full}`);
    }
  }

  async function deleteVideo(videoId) {
    try {
      const res = await apiFetch(`/v1/videos/${encodeURIComponent(videoId)}`, {
        method: 'DELETE',
      });
      if (res.status === 204 || res.ok) {
        logEvent('ok', `DELETE /v1/videos/${videoId} -> ${res.status}`);
        if (state.selectedVideo && state.selectedVideo.id === videoId) {
          clearActivePlayer();
        }
        await pollSystemState(false);
      } else {
        const msg = await safeReadErrorMessage(res);
        logEvent('err', `DELETE /v1/videos/${videoId} -> ${res.status}: ${msg}`);
      }
    } catch (err) {
      logEvent('err', `Delete failed: ${err.message}`);
    }
  }

  async function selectVideo(videoId) {
    try {
      const res = await apiFetch(`/v1/videos/${encodeURIComponent(videoId)}`);
      if (!res.ok) {
        const msg = await safeReadErrorMessage(res);
        logEvent('err', `GET /v1/videos/${videoId} -> ${res.status}: ${msg}`);
        return;
      }
      const video = await res.json();
      state.selectedVideo = video;
      logEvent(
        'info',
        `Selected video ${video.id} (${video.status}, ${Array.isArray(video.renditions) ? video.renditions.length : 0} renditions)`,
      );
      renderSelectedVideoDetails(video);
      renderVideoLibrary(state.videos);

      if (video.status === 'ready') {
        if (state.protocol === 'dash' && !video.has_dash) {
          state.protocol = 'hls';
        }
        await loadActiveStream();
      } else {
        destroyPlayers();
        dom.telEngine.textContent = video.status;
        await probeEndpoint(video.hls_url, { label: 'GET master.m3u8' });
      }
    } catch (err) {
      logEvent('err', `Inspect failed: ${err.message}`);
    }
  }

  function renderSelectedVideoDetails(video) {
    const title = video.title || video.original_filename || video.id;
    dom.activeVideoSummary.textContent = `${title} · ${video.id} · status=${video.status}`;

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
    dom.activeVideoSummary.textContent = 'Select a ready video from the library to play and inspect';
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
    dom.videoPlayer.removeAttribute('src');
    dom.videoPlayer.load();
    dom.qualitySelect.replaceChildren(new Option('Auto (ABR)', '-1'));
    dom.qualitySelect.disabled = true;
  }

  function currentMasterUrl() {
    if (!state.selectedVideo) return '';
    const basePath = state.selectedVideo.hls_url;
    const filter = state.activeProfilesFilter.trim();
    if (!filter) return apiUrl(basePath);
    return apiUrl(`${basePath}?profiles=${encodeURIComponent(filter)}`);
  }

  async function loadActiveStream() {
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

  async function attachHls(streamUrl) {
    dom.profilesFeedback.textContent = '';

    // Pre-flight manifest fetch when ?profiles= is active or for transparent diagnostics.
    try {
      const probeRes = await fetch(streamUrl, { headers: authHeaders() });
      if (!probeRes.ok) {
        const msg = await safeReadErrorMessage(probeRes);
        dom.profilesFeedback.textContent = `HTTP ${probeRes.status}: ${msg}`;
        logEvent('err', `HLS manifest ${streamUrl} -> ${probeRes.status}: ${msg}`);
        return;
      }
    } catch (err) {
      dom.profilesFeedback.textContent = `Fetch error: ${err.message}`;
      logEvent('err', `HLS manifest check failed: ${err.message}`);
      return;
    }

    if (window.Hls && window.Hls.isSupported()) {
      const hls = new window.Hls({
        enableWorker: true,
        xhrSetup: (xhr) => {
          if (state.authToken) {
            xhr.setRequestHeader('Authorization', `Bearer ${state.authToken}`);
          }
        },
      });
      state.hls = hls;
      dom.telEngine.textContent = 'hls.js';

      hls.on(window.Hls.Events.MANIFEST_PARSED, (_evt, data) => {
        const levels = data.levels || hls.levels || [];
        populateHlsQualitySelector(levels);
        logEvent('ok', `hls.js manifest parsed (${levels.length} quality rungs)`);
      });

      hls.on(window.Hls.Events.LEVEL_SWITCHED, (_evt, data) => {
        const lvl = hls.levels[data.level];
        const desc = lvl ? `${lvl.width}x${lvl.height} (${formatBitrate(lvl.bitrate)})` : `level ${data.level}`;
        logEvent('info', `ABR switched to ${desc}`);
      });

      hls.on(window.Hls.Events.ERROR, (_evt, data) => {
        if (data.fatal) {
          logEvent('err', `hls.js fatal error (${data.type}): ${data.details}`);
        } else {
          logEvent('warn', `hls.js error: ${data.details}`);
        }
      });

      hls.loadSource(streamUrl);
      hls.attachMedia(dom.videoPlayer);
      return;
    }

    if (dom.videoPlayer.canPlayType('application/vnd.apple.mpegurl')) {
      dom.telEngine.textContent = 'Safari native HLS';
      dom.videoPlayer.src = streamUrl;
      logEvent('ok', `Attached native HLS stream: ${streamUrl}`);
      return;
    }

    dom.telEngine.textContent = 'Unsupported';
    logEvent('err', 'Neither hls.js nor native HLS playback is supported in this browser.');
  }

  function populateHlsQualitySelector(levels) {
    dom.qualitySelect.replaceChildren(new Option('Auto (ABR)', '-1'));
    levels.forEach((lvl, idx) => {
      const label = lvl.height
        ? `${lvl.height}p — ${formatBitrate(lvl.bitrate)}`
        : `Level ${idx} — ${formatBitrate(lvl.bitrate)}`;
      dom.qualitySelect.appendChild(new Option(label, String(idx)));
    });
    dom.qualitySelect.value = '-1';
    dom.qualitySelect.disabled = levels.length === 0;
  }

  async function attachShakaDash(mpdUrl) {
    if (!window.shaka || !window.shaka.Player) {
      dom.telEngine.textContent = 'Shaka missing';
      logEvent('err', 'shaka-player script is not loaded.');
      return;
    }

    window.shaka.polyfill.installAll();
    if (!window.shaka.Player.isBrowserSupported()) {
      dom.telEngine.textContent = 'Unsupported';
      logEvent('err', 'Shaka Player is not supported in this browser.');
      return;
    }

    const player = new window.shaka.Player();
    await player.attach(dom.videoPlayer);
    state.shaka = player;
    dom.telEngine.textContent = 'shaka-player (DASH)';

    if (state.authToken) {
      player.getNetworkingEngine().registerRequestFilter((_type, request) => {
        request.headers.Authorization = `Bearer ${state.authToken}`;
      });
    }

    player.addEventListener('error', (event) => {
      const detail = event.detail || event;
      logEvent('err', `Shaka error code ${detail.code ?? '?'}: ${detail.message || 'playback error'}`);
    });

    player.addEventListener('adaptation', () => {
      const active = player.getVariantTracks().find((t) => t.active);
      if (active) {
        logEvent('info', `DASH ABR adapted to ${active.width}x${active.height} (${formatBitrate(active.bandwidth)})`);
      }
    });

    try {
      await player.load(mpdUrl);
      const tracks = player.getVariantTracks();
      populateShakaQualitySelector(tracks);
      logEvent('ok', `Loaded DASH MPD (${tracks.length} variant tracks)`);
    } catch (err) {
      logEvent('err', `Failed to load DASH MPD: ${err.message || err.code}`);
    }
  }

  function populateShakaQualitySelector(tracks) {
    dom.qualitySelect.replaceChildren(new Option('Auto (ABR)', '-1'));
    tracks.forEach((track) => {
      const label = track.height
        ? `${track.height}p — ${formatBitrate(track.bandwidth)}`
        : `Track ${track.id} — ${formatBitrate(track.bandwidth)}`;
      dom.qualitySelect.appendChild(new Option(label, String(track.id)));
    });
    dom.qualitySelect.value = '-1';
    dom.qualitySelect.disabled = tracks.length === 0;
  }

  function handleQualitySelectionChange() {
    const val = dom.qualitySelect.value;
    if (state.hls) {
      const level = Number.parseInt(val, 10);
      state.hls.currentLevel = Number.isNaN(level) ? -1 : level;
      logEvent('info', level === -1 ? 'HLS quality set to Auto (ABR)' : `HLS quality locked to level ${level}`);
    } else if (state.shaka) {
      if (val === '-1') {
        state.shaka.configure({ abr: { enabled: true } });
        logEvent('info', 'DASH quality set to Auto (ABR)');
      } else {
        const trackId = Number.parseInt(val, 10);
        const track = state.shaka.getVariantTracks().find((t) => t.id === trackId);
        if (track) {
          state.shaka.configure({ abr: { enabled: false } });
          state.shaka.selectVariantTrack(track, true);
          logEvent('info', `DASH quality locked to ${track.height}p`);
        }
      }
    }
  }

  function updateTelemetry() {
    const v = dom.videoPlayer;
    if (!v || !state.selectedVideo) return;

    if (v.videoWidth && v.videoHeight) {
      dom.telResolution.textContent = `${v.videoWidth}x${v.videoHeight}`;
    } else {
      dom.telResolution.textContent = '—';
    }

    let bufferedAhead = 0;
    const t = v.currentTime || 0;
    for (let i = 0; i < v.buffered.length; i += 1) {
      if (t >= v.buffered.start(i) && t <= v.buffered.end(i)) {
        bufferedAhead = v.buffered.end(i) - t;
        break;
      }
    }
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
    } else {
      dom.telBitrate.textContent = '—';
    }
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
      logEvent(logLevel, `${label} -> HTTP ${res.status}${rangeHeader ? ` [${rangeHeader}]` : ''}`);
    } catch (err) {
      dom.probeStatus.textContent = 'Network Error';
      dom.probePreview.textContent = err.message;
      logEvent('err', `${label} failed: ${err.message}`);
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

  function bindEvents() {
    dom.applyConfigBtn.addEventListener('click', () => {
      state.apiBase = normalizeBaseUrl(dom.apiBaseInput.value);
      dom.apiBaseInput.value = state.apiBase;
      state.authToken = dom.authTokenInput.value.trim();
      logEvent('info', `API Base set to ${state.apiBase}`);
      pollSystemState(true);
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

    // Player & profile filters
    dom.protoHlsBtn.addEventListener('click', () => {
      state.protocol = 'hls';
      loadActiveStream();
    });
    dom.protoDashBtn.addEventListener('click', () => {
      if (state.selectedVideo?.has_dash) {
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

    dom.clearLogBtn.addEventListener('click', () => {
      dom.eventLog.replaceChildren();
    });
  }

  function init() {
    cacheDom();
    dom.apiBaseInput.value = state.apiBase;
    bindEvents();
    updateUploadButtons();
    pollSystemState(false);
    startAutoPolling();
    state.telemetryTimer = setInterval(updateTelemetry, 500);
  }

  document.addEventListener('DOMContentLoaded', init);
})();
