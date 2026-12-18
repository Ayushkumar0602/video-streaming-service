(() => {
  'use strict';

  const TUS_VERSION = '1.0.0';
  const MAX_LOG_ENTRIES = 250;
  const ABR_BANDWIDTH_STORAGE_KEY = 'vss_abr_bandwidth_v2';
  const ABR_BANDWIDTH_TTL_MS = 10 * 60 * 1000;
  const DEFAULT_OPTIMISTIC_BW_BPS = 6_000_000;
  const MIN_ABR_BANDWIDTH_BPS = 350_000;
  const MAX_ABR_BANDWIDTH_BPS = 50_000_000;
  const ABR_EWMA_UP_ALPHA = 0.28;
  const ABR_EWMA_DOWN_ALPHA = 0.55;

  const state = {
    apiBase: defaultApiBase(),
    authToken: '',
    activeTab: 'watch', // 'watch' | 'library' | 'lab'
    theaterMode: false,
    statsVisible: false,
    autoRefresh: true,
    pollTimer: null,
    telemetryTimer: null,
    jwtCountdownTimer: null,
    jwtWarningDismissedForToken: null,
    authRequiredNotified: false,
    transcodePollTimer: null,
    serverLogsPollTimer: null,
    serverLogsAutoPoll: false,
    health: null,
    storageFilter: 'all', // 'all' | 'local' | 'r2'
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
    restoreAutoAfterSwitch: false,
    hlsPrevLevelIndex: -1,
    shakaPrevTrackId: null,
    lastShakaBandwidthPersistedAt: 0,
    prefetchedManifests: new Set(),
    playbackCookieVideos: new Set(),
    storyboard: {
      vttUrl: null,
      cues: [],
      spriteUrl: null,
      spriteObjectUrl: null,
      dragging: false,
      fetchToken: 0,
    },
    fragGuard: {
      timer: null,
      sn: null,
      level: -1,
      durationSecs: 4,
      startedAt: 0,
      bytesLoaded: 0,
      bytesTotal: 0,
      trippedForSn: null,
    },
    clientLogs: [],
    serverLogs: [],
    logFilter: 'all',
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

  function isLoopbackHostname(hostname) {
    const host = String(hostname || '').toLowerCase();
    return host === 'localhost' || host === '127.0.0.1' || host === '::1' || host === '[::1]';
  }

  function getAllowedApiOrigins() {
    const origins = new Set();
    if (Array.isArray(window.STREAM_ALLOWED_API_ORIGINS)) {
      for (const raw of window.STREAM_ALLOWED_API_ORIGINS) {
        try {
          origins.add(new URL(String(raw)).origin);
        } catch {
          // Ignore invalid origin entries.
        }
      }
    }
    const meta = document.querySelector?.('meta[name="stream-allowed-api-origins"]');
    const content = meta?.getAttribute?.('content') || '';
    for (const item of content.split(',')) {
      const trimmed = item.trim();
      if (!trimmed) continue;
      try {
        origins.add(new URL(trimmed).origin);
      } catch {
        // Ignore invalid origin entries.
      }
    }
    return origins;
  }

  function isTrustedApiOrigin(parsedUrl) {
    if (!parsedUrl) return false;
    const pageOrigin = String(window.location?.origin || '');
    if (!pageOrigin || pageOrigin === 'null') {
      return parsedUrl.protocol === 'https:' || isLoopbackHostname(parsedUrl.hostname);
    }
    let pageUrl;
    try {
      pageUrl = new URL(pageOrigin);
    } catch {
      return parsedUrl.protocol === 'https:' || isLoopbackHostname(parsedUrl.hostname);
    }
    if (parsedUrl.origin === pageUrl.origin) {
      return true;
    }
    if (isLoopbackHostname(parsedUrl.hostname) && isLoopbackHostname(pageUrl.hostname)) {
      return true;
    }
    if (parsedUrl.protocol !== 'https:') {
      return false;
    }
    return getAllowedApiOrigins().has(parsedUrl.origin);
  }

  function isSameOriginAsPage(targetUrl) {
    try {
      const pageOrigin = String(window.location?.origin || '');
      if (!pageOrigin || pageOrigin === 'null') return false;
      const target = new URL(targetUrl, pageOrigin);
      return target.origin === pageOrigin;
    } catch {
      return false;
    }
  }

  function normalizeBaseUrl(raw) {
    const trimmed = (raw || '').trim().replace(/\/+$/, '');
    const candidate = trimmed || defaultApiBase();
    try {
      const parsed = new URL(candidate, window.location.origin);
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
        return defaultApiBase();
      }
      if (!isTrustedApiOrigin(parsed)) {
        logEvent(
          'warn',
          `Rejected untrusted cross-origin API Base (${parsed.origin}); reverting to ${defaultApiBase()}`,
          'general',
        );
        return defaultApiBase();
      }
      return parsed.origin + parsed.pathname.replace(/\/+$/, '');
    } catch {
      return defaultApiBase();
    }
  }

  function sanitizeMediaCssUrl(rawUrl) {
    const candidate = String(rawUrl || '').trim();
    if (!candidate) return null;
    try {
      const parsed = new URL(candidate, window.location.origin);
      if (!['http:', 'https:', 'blob:'].includes(parsed.protocol)) {
        return null;
      }
      const href = parsed.href;
      if (/["'\\\r\n]/.test(href)) {
        return null;
      }
      return href;
    } catch {
      return null;
    }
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

  function redactTokenQuery(rawUrl) {
    const raw = String(rawUrl || '');
    if (!raw) return raw;
    try {
      const qIdx = raw.indexOf('?');
      if (qIdx === -1) return raw;
      const hashIdx = raw.indexOf('#', qIdx);
      const base = raw.slice(0, qIdx);
      const query = hashIdx === -1 ? raw.slice(qIdx + 1) : raw.slice(qIdx + 1, hashIdx);
      const hash = hashIdx === -1 ? '' : raw.slice(hashIdx);
      const redactedQuery = query
        .split('&')
        .map((pair) => {
          const eqIdx = pair.indexOf('=');
          if (eqIdx === -1) return pair;
          const key = pair.slice(0, eqIdx);
          const lower = key.toLowerCase();
          if (
            lower === 'token'
            || lower === 'signature'
            || lower === 'sig'
            || lower === 'x-amz-signature'
            || lower === 'x-amz-security-token'
          ) {
            return `${key}=REDACTED`;
          }
          return pair;
        })
        .join('&');
      return `${base}?${redactedQuery}${hash}`;
    } catch {
      return raw.replace(
        /([?&](?:token|signature|sig|x-amz-signature|x-amz-security-token)=)[^&#]*/gi,
        '$1REDACTED',
      );
    }
  }

  function authHeaders(extra = {}) {
    const headers = { 'X-Requested-With': 'XMLHttpRequest', ...extra };
    if (state.authToken) {
      headers.Authorization = `Bearer ${state.authToken}`;
    }
    return headers;
  }

  // ---------------- Device, Connection & Optimistic ABR Strategy ----------------

  function clampBandwidthBps(bps) {
    if (!Number.isFinite(bps) || bps <= 0) return DEFAULT_OPTIMISTIC_BW_BPS;
    return Math.min(MAX_ABR_BANDWIDTH_BPS, Math.max(MIN_ABR_BANDWIDTH_BPS, Math.round(bps)));
  }

  function readMeasuredBandwidthRecord() {
    try {
      const raw = window.localStorage.getItem(ABR_BANDWIDTH_STORAGE_KEY);
      if (!raw) return null;
      const parsed = JSON.parse(raw);
      if (
        parsed
        && Number.isFinite(parsed.bps)
        && parsed.bps > 0
        && Number.isFinite(parsed.measuredAt)
        && (Date.now() - parsed.measuredAt) < ABR_BANDWIDTH_TTL_MS
      ) {
        return { bps: clampBandwidthBps(parsed.bps), measuredAt: parsed.measuredAt };
      }
    } catch {
      // Ignore malformed or restricted storage.
    }
    return null;
  }

  function getInitialBandwidthBps() {
    const recent = readMeasuredBandwidthRecord();
    if (recent) return recent.bps;
    const conn = getConnectionHint();
    if (conn.saveData || conn.effectiveType === 'slow-2g' || conn.effectiveType === '2g') {
      return 500_000;
    }
    if (conn.effectiveType === '3g') {
      return 1_400_000;
    }
    if (conn.downlinkBps > 0) {
      return clampBandwidthBps(Math.max(conn.downlinkBps, DEFAULT_OPTIMISTIC_BW_BPS));
    }
    return DEFAULT_OPTIMISTIC_BW_BPS;
  }

  function persistBandwidthBps(measuredBps, { forceDrop = false } = {}) {
    if (!Number.isFinite(measuredBps) || measuredBps <= 0) {
      return getInitialBandwidthBps();
    }
    const prev = getInitialBandwidthBps();
    const clampedMeasured = clampBandwidthBps(measuredBps);
    let next;
    if (forceDrop) {
      next = clampBandwidthBps(Math.min(prev * 0.65, clampedMeasured));
    } else {
      const alpha = clampedMeasured < prev ? ABR_EWMA_DOWN_ALPHA : ABR_EWMA_UP_ALPHA;
      next = clampBandwidthBps(prev * (1 - alpha) + clampedMeasured * alpha);
    }
    try {
      window.localStorage.setItem(
        ABR_BANDWIDTH_STORAGE_KEY,
        JSON.stringify({ bps: next, measuredAt: Date.now() }),
      );
    } catch {
      // Ignore storage access errors in private browsing.
    }
    return next;
  }

  function getConnectionHint() {
    const conn = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
    if (!conn) {
      return { saveData: false, effectiveType: 'unknown', downlinkBps: 0 };
    }
    const downlinkMbps = Number(conn.downlink);
    return {
      saveData: Boolean(conn.saveData),
      effectiveType: String(conn.effectiveType || 'unknown').toLowerCase(),
      downlinkBps: Number.isFinite(downlinkMbps) && downlinkMbps > 0 ? downlinkMbps * 1_000_000 : 0,
    };
  }

  function getDeviceViewportCapHeight(videoEl) {
    const dpr = Math.min(Math.max(window.devicePixelRatio || 1, 1), 2);
    const viewportWidth = window.innerWidth || 1280;
    if (viewportWidth < 640) {
      const mobilePhysicalHeight = Math.round((viewportWidth * 9 / 16) * dpr);
      return mobilePhysicalHeight >= 700 ? 720 : 480;
    }
    const playerWidth = Math.max(videoEl?.clientWidth || 0, Math.round(viewportWidth * 0.62), 720);
    const playerHeight = Math.max(videoEl?.clientHeight || 0, Math.round((playerWidth * 9) / 16));
    const screenBudget = Math.max(playerHeight * dpr, 1080);
    return screenBudget;
  }

  function resolveOptimisticStartLevel(levels, videoEl) {
    if (!Array.isArray(levels) || levels.length === 0) {
      return { startIndex: -1, capHeight: 1080, seededBwBps: DEFAULT_OPTIMISTIC_BW_BPS, reason: 'none' };
    }

    const deviceCapHeight = getDeviceViewportCapHeight(videoEl);
    const conn = getConnectionHint();
    const recentBw = readMeasuredBandwidthRecord();

    // Find highest index fitting device display budget (levels are sorted low -> high bitrate in hls.js).
    let highestDeviceIdx = 0;
    for (let i = 0; i < levels.length; i += 1) {
      const h = Number(levels[i].height) || 0;
      if (h === 0 || h <= deviceCapHeight) {
        highestDeviceIdx = i;
      }
    }

    // Explicit network constraints override optimistic high-start cleanly.
    if (conn.saveData || conn.effectiveType === '2g' || conn.effectiveType === 'slow-2g') {
      return {
        startIndex: 0,
        capHeight: deviceCapHeight,
        seededBwBps: Math.max(MIN_ABR_BANDWIDTH_BPS, levels[0].bitrate || 500_000),
        reason: `constrained-${conn.saveData ? 'saveData' : conn.effectiveType}`,
      };
    }

    if (conn.effectiveType === '3g') {
      let idx3g = 0;
      for (let i = 0; i <= highestDeviceIdx; i += 1) {
        if ((Number(levels[i].height) || 0) <= 480 && (Number(levels[i].bitrate) || 0) <= 1_800_000) {
          idx3g = i;
        }
      }
      return {
        startIndex: idx3g,
        capHeight: deviceCapHeight,
        seededBwBps: Math.max(1_200_000, (levels[idx3g].bitrate || 900_000) * 1.25),
        reason: 'network-3g',
      };
    }

    // Only start below top device rung if a *recent* real bottleneck (< 1.5 Mbps) was measured.
    if (recentBw && recentBw.bps < 1_500_000) {
      let fitIdx = 0;
      for (let i = 0; i <= highestDeviceIdx; i += 1) {
        if ((Number(levels[i].bitrate) || 0) <= recentBw.bps * 1.15) {
          fitIdx = i;
        }
      }
      return {
        startIndex: fitIdx,
        capHeight: deviceCapHeight,
        seededBwBps: recentBw.bps,
        reason: 'recent-bw-history',
      };
    }

    // Optimistic High Start: begin directly at the highest device-capable rung (e.g. 1080p)
    // and let the bottleneck guard + fast EWMA downgrade immediately if the link cannot sustain it.
    const chosenLvl = levels[highestDeviceIdx];
    const seededBwBps = clampBandwidthBps(
      Math.max(
        getInitialBandwidthBps(),
        (Number(chosenLvl?.bitrate) || 2_800_000) * 1.4,
      ),
    );
    return {
      startIndex: highestDeviceIdx,
      capHeight: deviceCapHeight,
      seededBwBps,
      reason: 'optimistic-high',
    };
  }

  function stopFragBottleneckWatchdog() {
    if (state.fragGuard.timer) {
      clearInterval(state.fragGuard.timer);
      state.fragGuard.timer = null;
    }
  }

  function startFragBottleneckWatchdog(hls, frag) {
    stopFragBottleneckWatchdog();
    if (!hls || !frag || state.selectedQualityValue !== '-1') return;

    const lvlIdx = Number(frag.level);
    if (!Number.isFinite(lvlIdx) || lvlIdx <= 0) return;

    const lvl = hls.levels?.[lvlIdx];
    const lvlBitrate = Number(lvl?.bitrate) || 1_500_000;
    const fragDurSecs = Number.isFinite(frag.duration) && frag.duration > 0 ? frag.duration : 4;

    state.fragGuard = {
      timer: null,
      sn: frag.sn,
      level: lvlIdx,
      durationSecs: fragDurSecs,
      startedAt: performance.now(),
      bytesLoaded: 0,
      bytesTotal: 0,
      trippedForSn: null,
    };

    state.fragGuard.timer = setInterval(() => {
      if (!state.hls || state.hls !== hls || state.selectedQualityValue !== '-1') {
        stopFragBottleneckWatchdog();
        return;
      }
      if (state.fragGuard.trippedForSn === frag.sn) {
        stopFragBottleneckWatchdog();
        return;
      }

      const elapsedMs = performance.now() - state.fragGuard.startedAt;
      const bytesLoaded = state.fragGuard.bytesLoaded;
      const bytesTotal = state.fragGuard.bytesTotal;
      const bufAhead = getBufferedAheadSeconds(dom.videoPlayer);
      const isColdStart = !dom.videoPlayer || dom.videoPlayer.readyState < 2 || bufAhead < 1.2;

      const partialBps = (bytesLoaded > 8192 && elapsedMs > 250)
        ? (bytesLoaded * 8 * 1000) / elapsedMs
        : null;

      let bottleneckTriggered = false;
      if (isColdStart) {
        if (elapsedMs >= 1800 && bytesLoaded < 16384) {
          bottleneckTriggered = true;
        } else if (elapsedMs >= 1500 && partialBps !== null && partialBps < lvlBitrate * 0.72) {
          const remainingBytes = bytesTotal > bytesLoaded
            ? (bytesTotal - bytesLoaded)
            : Math.max(0, (lvlBitrate * fragDurSecs) / 8 - bytesLoaded);
          const projectedRemainingMs = (remainingBytes * 8 * 1000) / Math.max(partialBps, 64_000);
          if (elapsedMs + projectedRemainingMs > 2800) {
            bottleneckTriggered = true;
          }
        }
      } else if (bufAhead < 4.0 && elapsedMs >= 1200 && partialBps !== null && partialBps < lvlBitrate * 0.62) {
        bottleneckTriggered = true;
      }

      if (!bottleneckTriggered) return;

      state.fragGuard.trippedForSn = frag.sn;
      stopFragBottleneckWatchdog();

      const fallbackCapBps = partialBps !== null ? partialBps * 0.85 : lvlBitrate * 0.42;
      let targetIdx = 0;
      for (let i = 0; i < lvlIdx; i += 1) {
        const candidateBitrate = Number(hls.levels?.[i]?.bitrate) || 0;
        if (candidateBitrate <= fallbackCapBps) {
          targetIdx = i;
        }
      }
      if (targetIdx >= lvlIdx) {
        targetIdx = Math.max(0, lvlIdx - 1);
      }

      const prevRung = formatRungShort(lvl, lvlIdx);
      const nextLvl = hls.levels?.[targetIdx];
      const nextRung = formatRungShort(nextLvl, targetIdx);
      const tpDesc = partialBps ? formatBitrate(partialBps) : 'TTFB stall';

      persistBandwidthBps(partialBps || Math.max(MIN_ABR_BANDWIDTH_BPS, (nextLvl?.bitrate || 700_000) * 0.85), {
        forceDrop: true,
      });

      state.pendingSwitchReason = 'bottleneck';
      logEvent(
        'warn',
        `Bottleneck guard (${Math.round(elapsedMs)}ms on ${prevRung}, ${tpDesc}) -> immediate switch to ${nextRung}`,
        'abr',
      );

      if (isColdStart) {
        state.restoreAutoAfterSwitch = true;
        hls.nextLevel = targetIdx;
        hls.loadLevel = targetIdx;
        hls.startLoad(dom.videoPlayer.currentTime || 0);
      } else {
        hls.nextLoadLevel = targetIdx;
        hls.loadLevel = targetIdx;
      }
    }, 200);
  }

  // ---------------- Shared UI & Format Helpers ----------------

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
    const merged = [...state.clientLogs, ...state.serverLogs]
      .sort((a, b) => b.timestampMs - a.timestampMs);

    if (dom.eventLog) {
      const filtered = merged
        .filter((entry) => matchesLogFilter(entry, state.logFilter))
        .slice(0, MAX_LOG_ENTRIES);

      if (filtered.length === 0) {
        dom.eventLog.replaceChildren(
          el('div', 'muted', 'No diagnostic entries match the current filter.'),
        );
      } else {
        const fragment = document.createDocumentFragment();
        for (const entry of filtered) {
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
    }

    if (dom.watchMiniLog) {
      const recentWatchEvents = state.clientLogs
        .filter((e) => e.category === 'abr' || e.category === 'network' || e.category === 'error')
        .slice(0, 7);
      if (recentWatchEvents.length === 0) {
        dom.watchMiniLog.replaceChildren(el('div', 'muted', 'Waiting for stream playback…'));
      } else {
        const miniFrag = document.createDocumentFragment();
        for (const entry of recentWatchEvents) {
          const badge = categoryBadgeInfo(entry);
          const row = el('div', `mini-log-row log-level-${entry.level}`);
          row.textContent = `[${entry.timeLabel} ${badge.label}] ${entry.message}`;
          miniFrag.appendChild(row);
        }
        dom.watchMiniLog.replaceChildren(miniFrag);
      }
    }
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
    if (!manual && document.hidden) return;
    try {
      const res = await apiFetch('/v1/diagnostics/logs?limit=100');
      if (!res.ok) {
        if (manual) {
          const msg = await safeReadErrorMessage(res);
          const hint = res.status === 404
            ? ' (admin diagnostics logs are isolated to :9090/admin/ on dual-port deployments)'
            : '';
          logEvent('warn', `GET /v1/diagnostics/logs -> ${res.status}: ${msg}${hint}`, 'network');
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
      custom_stream_url: state.customStreamUrl ? redactTokenQuery(state.customStreamUrl) : null,
      protocol: state.protocol,
      abr_bandwidth_bps: getInitialBandwidthBps(),
      connection_hint: getConnectionHint(),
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
    if (!dom.connectionPill) return;
    dom.connectionPill.className = `status-pill status-${kind}`;
    dom.connectionPill.textContent = text;
  }

  function switchTab(tabName) {
    if (!['watch', 'library', 'lab'].includes(tabName)) return;
    state.activeTab = tabName;

    const map = [
      { key: 'watch', btn: dom.navTabWatch, panel: dom.tabPanelWatch },
      { key: 'library', btn: dom.navTabLibrary, panel: dom.tabPanelLibrary },
      { key: 'lab', btn: dom.navTabLab, panel: dom.tabPanelLab },
    ];
    for (const item of map) {
      const active = item.key === tabName;
      if (item.btn) {
        item.btn.classList.toggle('active', active);
        item.btn.setAttribute('aria-selected', active ? 'true' : 'false');
      }
      if (item.panel) {
        item.panel.classList.toggle('hidden', !active);
      }
    }
  }

  function toggleSettingsDrawer(forceState = null) {
    if (!dom.connectionDrawer || !dom.toggleSettingsBtn) return;
    const isHidden = dom.connectionDrawer.classList.contains('hidden');
    const shouldShow = forceState !== null ? Boolean(forceState) : isHidden;
    dom.connectionDrawer.classList.toggle('hidden', !shouldShow);
    dom.toggleSettingsBtn.setAttribute('aria-expanded', shouldShow ? 'true' : 'false');
  }

  function toggleStatsOverlay(forceState = null) {
    state.statsVisible = forceState !== null ? Boolean(forceState) : !state.statsVisible;
    if (dom.statsOverlay) {
      dom.statsOverlay.classList.toggle('hidden', !state.statsVisible);
    }
    if (dom.toggleStatsBtn) {
      dom.toggleStatsBtn.classList.toggle('btn-primary', state.statsVisible);
      dom.toggleStatsBtn.classList.toggle('btn-secondary', !state.statsVisible);
    }
    updateTelemetry();
  }

  function toggleTheaterMode(forceState = null) {
    state.theaterMode = forceState !== null ? Boolean(forceState) : !state.theaterMode;
    if (dom.watchLayout) {
      dom.watchLayout.classList.toggle('theater-mode', state.theaterMode);
    }
    if (dom.theaterModeBtn) {
      dom.theaterModeBtn.classList.toggle('btn-primary', state.theaterMode);
      dom.theaterModeBtn.classList.toggle('btn-secondary', !state.theaterMode);
    }
  }

  function cacheDom() {
    const ids = [
      'nav-tab-watch', 'nav-tab-library', 'nav-tab-lab', 'nav-library-badge',
      'tab-panel-watch', 'tab-panel-library', 'tab-panel-lab',
      'toggle-settings-btn', 'connection-drawer',
      'api-base-input', 'auth-token-input', 'apply-config-btn', 'clear-token-btn', 'auto-refresh-toggle',
      'refresh-now-btn', 'token-expiry-pill', 'jwt-expiry-banner',
      'jwt-expiry-banner-text', 'jwt-banner-refresh-btn', 'jwt-banner-dismiss-btn',
      'studio-auth-banner', 'studio-auth-banner-text', 'auth-banner-open-btn',
      'header-storage-pill', 'connection-pill', 'health-updated-at', 'health-mode',
      'health-storage', 'health-encoder', 'health-concurrency', 'health-tools',
      'health-profiles', 'count-uploading', 'count-queued', 'count-processing',
      'count-ready', 'count-failed', 'probe-tus-options-btn',
      'dropzone', 'file-input',
      'selected-file-label', 'upload-title-input', 'upload-webhook-input',
      'upload-mode-select', 'chunk-size-field', 'chunk-size-select', 'upload-storage-select',
      'start-upload-btn',
      'pause-upload-btn', 'resume-upload-btn', 'reset-upload-btn', 'upload-stage-label',
      'upload-bytes-label', 'upload-progress-bar', 'transcode-stage-label',
      'transcode-pct-label', 'transcode-progress-bar', 'pipeline-stepper', 'library-count',
      'library-storage-filters', 'video-library-list',
      'watch-layout', 'watch-storage-filters',
      'watch-queue-list', 'watch-mini-log',
      'jump-to-upload-btn', 'jump-to-lab-btn',
      'active-video-title', 'active-video-summary', 'selected-video-links',
      'selected-copy-watch-btn', 'selected-open-watch-btn', 'selected-copy-hls-btn',
      'selected-copy-dash-btn', 'toggle-stats-btn', 'theater-mode-btn',
      'proto-hls-btn', 'proto-dash-btn', 'reload-player-btn', 'video-player',
      'scrub-bar-wrap', 'scrub-tooltip', 'scrub-thumb', 'scrub-tooltip-time',
      'scrub-current-time', 'scrub-track', 'scrub-buffer', 'scrub-progress',
      'scrub-hover-indicator', 'scrub-duration-time',
      'quality-hud', 'quality-hud-primary', 'quality-hud-secondary',
      'stats-overlay', 'close-stats-btn', 'nerd-video-id', 'nerd-viewport',
      'nerd-quality', 'nerd-connection', 'nerd-bandwidth', 'nerd-buffer', 'nerd-frames',
      'custom-stream-url', 'play-custom-url-btn', 'quality-select', 'quality-pills',
      'profile-checkboxes', 'profiles-custom-input', 'apply-profiles-btn',
      'test-invalid-profiles-btn', 'profiles-feedback', 'tel-engine', 'tel-resolution',
      'tel-bitrate', 'tel-buffer', 'tel-frames', 'tel-renditions',
      'selected-renditions-panel', 'probe-master-btn', 'probe-mpd-btn',
      'probe-init-btn', 'probe-seg-btn', 'probe-url', 'probe-status', 'probe-ctype',
      'probe-crange', 'probe-cache', 'probe-clen', 'probe-preview',
      'server-logs-auto-toggle', 'refresh-server-logs-btn', 'export-logs-btn',
      'clear-log-btn', 'log-filter-pills', 'event-log',
    ];
    for (const id of ids) {
      const camel = id.replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
      dom[camel] = document.getElementById(id);
    }
  }

  async function apiFetch(path, options = {}) {
    const url = apiUrl(path);
    const sameApi = isApiOriginUrl(url);
    const headers = sameApi
      ? authHeaders(options.headers || {})
      : { ...(options.headers || {}) };
    const credentials = options.credentials || (sameApi ? 'include' : 'same-origin');
    return fetch(url, { ...options, headers, credentials });
  }

  function prefetchVideoManifest(video) {
    if (!video || video.status !== 'ready' || !video.hls_url) return;
    if (state.prefetchedManifests.has(video.id)) return;
    state.prefetchedManifests.add(video.id);
    apiFetch(withPlaybackToken(video.hls_url, video.playback_token, video.id)).catch(() => { });
  }

  function normalizeStorageLocation(raw) {
    return window.StreamUploadManager
      ? window.StreamUploadManager.normalizeStorageLocation(raw)
      : (String(raw || '').trim().toLowerCase() || 'local');
  }

  function storageBadgeInfo(raw) {
    if (window.StreamUploadManager) {
      return window.StreamUploadManager.storageBadgeInfo(raw);
    }
    const loc = normalizeStorageLocation(raw);
    return { loc, label: loc, shortLabel: loc, className: 'storage-s3' };
  }

  function videoMatchesStorageFilter(video) {
    if (state.storageFilter === 'all') return true;
    const loc = normalizeStorageLocation(video?.storage_location);
    return loc === state.storageFilter;
  }

  function setStorageFilter(filter) {
    const normalized = String(filter || '').trim().toLowerCase() || 'all';
    state.storageFilter = normalized;
    for (const container of [dom.libraryStorageFilters, dom.watchStorageFilters]) {
      if (!container) continue;
      container.querySelectorAll('[data-storage-filter]').forEach((btn) => {
        btn.classList.toggle('active', btn.dataset.storageFilter === normalized);
      });
    }
    renderVideoLibrary(state.videos);
    renderWatchQueue(state.videos);
  }

  function renderStorageTargetDropdown(health, profiles, status, videos) {
    if (!dom.uploadStorageSelect) return;
    const mgr = window.StreamUploadManager;
    const options = mgr
      ? mgr.buildStorageTargetOptions({
          healthBackend: health?.storage_backend || 'local',
          profiles,
          status,
          videos,
        })
      : [{ value: 'auto', label: 'Default (Active Destination)' }];
    const prevValue = dom.uploadStorageSelect.value || 'auto';
    const optionEls = options.map((opt) => {
      const o = document.createElement('option');
      o.value = opt.value;
      o.textContent = opt.label;
      return o;
    });
    dom.uploadStorageSelect.replaceChildren(...optionEls);
    const hasPrev = options.some((opt) => opt.value === prevValue);
    dom.uploadStorageSelect.value = hasPrev ? prevValue : 'auto';
  }

  let storageAdminEndpointsExposed = true;
  const posterUrlCache = new Map();
  let lastWatchQueueSig = '';
  let lastLibrarySig = '';

  function extractStreamVideoId(urlStr) {
    const m = String(urlStr || '').match(/\/streams\/([^/?#]+)\//);
    return m ? decodeURIComponent(m[1]) : null;
  }

  function hasActivePlaybackCookie(videoId) {
    return Boolean(videoId && state.playbackCookieVideos.has(videoId));
  }

  async function ensurePlaybackSession(video) {
    if (!video || !video.id) return false;
    // SameSite=Lax HttpOnly playback cookies work natively when UI & API share an origin.
    if (!isSameOriginAsPage(state.apiBase)) {
      state.playbackCookieVideos.delete(video.id);
      return false;
    }
    try {
      const res = await apiFetch(`/v1/videos/${encodeURIComponent(video.id)}/playback-session`, {
        method: 'POST',
        credentials: 'include',
      });
      if (res.status === 204) {
        state.playbackCookieVideos.add(video.id);
        posterUrlCache.delete(video.id);
        return true;
      }
      if (res.ok) {
        const data = await res.json().catch(() => null);
        if (data && data.cookie_enabled === false && data.playback_token) {
          video.playback_token = data.playback_token;
        }
      }
    } catch {
      // Fall back to query-token mode when cookie minting is unavailable.
    }
    state.playbackCookieVideos.delete(video.id);
    return false;
  }

  function withPlaybackToken(urlStr, playbackToken, videoId = null) {
    if (!urlStr) return urlStr;
    const resolvedVideoId = videoId || extractStreamVideoId(urlStr) || state.selectedVideo?.id || null;
    if (hasActivePlaybackCookie(resolvedVideoId)) {
      return urlStr;
    }
    if (!playbackToken) return urlStr;
    if (/[?&]token=/i.test(urlStr)) return urlStr;
    return `${urlStr}${urlStr.includes('?') ? '&' : '?'}token=${encodeURIComponent(playbackToken)}`;
  }

  function stablePosterUrl(video) {
    const base = apiUrl(video.poster_url);
    if (hasActivePlaybackCookie(video.id) || !video.playback_token) return base;
    const now = Date.now();
    const cached = posterUrlCache.get(video.id);
    if (cached && cached.base === base && now - cached.cachedAt < 600_000) {
      return cached.signed;
    }
    const signed = withPlaybackToken(base, video.playback_token, video.id);
    posterUrlCache.set(video.id, { base, signed, cachedAt: now });
    return signed;
  }

  function videosRenderSignature(videos) {
    const sel = state.selectedVideo ? state.selectedVideo.id : '';
    return `${state.storageFilter}|${sel}|` + videos.map((v) =>
      `${v.id}:${v.status}:${v.progress_pct ?? 0}:${v.stage_detail || ''}:${v.poster_url || ''}:${v.title || ''}:${v.storage_location || ''}`,
    ).join(';');
  }

  async function pollSystemState(manual = false) {
    if (!manual && document.hidden) return;
    try {
      const [healthRes, videosRes, profilesRes, statusRes] = await Promise.all([
        apiFetch('/healthz'),
        apiFetch('/v1/videos?limit=50&offset=0'),
        storageAdminEndpointsExposed
          ? apiFetch('/v1/storage/profiles').catch(() => null)
          : Promise.resolve(null),
        storageAdminEndpointsExposed
          ? apiFetch('/v1/storage/status').catch(() => null)
          : Promise.resolve(null),
      ]);
      if (
        profilesRes && (profilesRes.status === 401 || profilesRes.status === 403 || profilesRes.status === 404)
      ) {
        storageAdminEndpointsExposed = false;
      }
      if (
        statusRes && (statusRes.status === 401 || statusRes.status === 403 || statusRes.status === 404)
      ) {
        storageAdminEndpointsExposed = false;
      }

      if (!healthRes.ok) {
        throw new Error(`/healthz returned HTTP ${healthRes.status}`);
      }
      const health = await healthRes.json();
      state.health = health;
      renderHealth(health);

      const profiles = (profilesRes && profilesRes.ok)
        ? await profilesRes.json().catch(() => [])
        : [];
      const storageStatus = (statusRes && statusRes.ok)
        ? await statusRes.json().catch(() => null)
        : null;
      state.storageProfiles = Array.isArray(profiles) ? profiles : [];
      state.storageStatus = storageStatus;

      if (videosRes.ok) {
        state.authRequiredNotified = false;
        if (dom.studioAuthBanner) dom.studioAuthBanner.classList.add('hidden');
        const data = await videosRes.json();
        state.videos = Array.isArray(data.videos) ? data.videos : [];
        renderStorageTargetDropdown(health, state.storageProfiles, state.storageStatus, state.videos);
        renderCounts(state.videos);
        renderVideoLibrary(state.videos);
        renderWatchQueue(state.videos);
        syncSelectedVideoFromList();
        setConnectionPill('ready', `Connected (${health.mode || 'protected'})`);
      } else if (videosRes.status === 401) {
        renderStorageTargetDropdown(health, state.storageProfiles, state.storageStatus, state.videos || []);
        setConnectionPill('warn', 'Auth Required');
        if (dom.studioAuthBanner) dom.studioAuthBanner.classList.remove('hidden');
        if (!state.authRequiredNotified || manual) {
          state.authRequiredNotified = true;
          logEvent('warn', 'GET /v1/videos -> 401 Unauthorized (enter API Key / Bearer JWT in Settings)', 'network');
          if (manual) toggleSettingsDrawer(true);
        }
      } else {
        renderStorageTargetDropdown(health, state.storageProfiles, state.storageStatus, state.videos || []);
        const errText = await safeReadErrorMessage(videosRes);
        setConnectionPill('warn', `HTTP ${videosRes.status}`);
        logEvent('warn', `GET /v1/videos -> ${videosRes.status}: ${errText}`, 'network');
      }

      if (dom.healthUpdatedAt) {
        dom.healthUpdatedAt.textContent = `Last poll: ${new Date().toLocaleTimeString('en-GB', { hour12: false })}`;
      }
      if (manual && videosRes.ok) {
        logEvent('ok', `Refreshed /healthz & /v1/videos (${state.videos.length} videos)`, 'network');
      }
    } catch (err) {
      setConnectionPill('failed', 'Disconnected');
      logEvent('err', `Poll failed: ${err.message}`, 'error');
    }
  }

  function renderHealth(health) {
    const modeLabel = health.mode || 'protected';
    const backendLabel = health.storage_backend || 'restricted';
    dom.healthMode.textContent = `${health.status || 'ok'} / ${modeLabel}`;
    dom.healthStorage.textContent = backendLabel;
    if (dom.headerStoragePill) {
      dom.headerStoragePill.className = 'status-pill status-neutral';
      dom.headerStoragePill.textContent = `Storage: ${backendLabel}`;
    }

    if (health.worker_enabled === false) {
      dom.healthEncoder.textContent = 'disabled';
      dom.healthConcurrency.textContent = 'disabled';
      dom.healthTools.replaceChildren(
        el('span', 'badge badge-info', 'worker: disabled (api mode)'),
      );
    } else if (health.encoder === undefined && health.ffmpeg_available === undefined) {
      dom.healthEncoder.textContent = 'protected';
      dom.healthConcurrency.textContent = 'protected';
      dom.healthTools.replaceChildren(
        el('span', 'badge badge-neutral', 'hardened healthz'),
      );
    } else {
      dom.healthEncoder.textContent = health.encoder || '—';
      dom.healthConcurrency.textContent = String(health.max_concurrent_jobs ?? '—');
      dom.healthTools.replaceChildren(
        makeToolBadge('ffmpeg', health.ffmpeg_available),
        makeToolBadge('ffprobe', health.ffprobe_available),
        makeToolBadge('shaka', health.shaka_available),
      );
    }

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

    const knownTargets = [];
    if (state.health && state.health.storage_backend) {
      knownTargets.push(state.health.storage_backend);
    }
    if (Array.isArray(state.storageProfiles)) {
      for (const p of state.storageProfiles) {
        if (p && p.enabled !== false && p.id) knownTargets.push(p.id);
      }
    }
    const filterItems = window.StreamUploadManager
      ? window.StreamUploadManager.buildStorageFilterItems(videos, knownTargets)
      : [{ value: 'all', label: 'All', count: videos.length }];

    if (!filterItems.some((item) => item.value === state.storageFilter)) {
      state.storageFilter = 'all';
    }

    for (const container of [dom.watchStorageFilters, dom.libraryStorageFilters]) {
      if (!container) continue;
      const pills = filterItems.map((item) => {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = `filter-pill${state.storageFilter === item.value ? ' active' : ''}`;
        btn.dataset.storageFilter = item.value;
        btn.textContent = `${item.label} (${item.count})`;
        return btn;
      });
      container.replaceChildren(...pills);
    }

    if (dom.navLibraryBadge) {
      const inFlight = counts.uploading + counts.queued + counts.processing;
      dom.navLibraryBadge.textContent = inFlight > 0
        ? `${videos.length} (${inFlight} active)`
        : String(videos.length);
    }
  }

  function renderWatchQueue(videos) {
    if (!dom.watchQueueList) return;
    const filtered = videos.filter(videoMatchesStorageFilter);
    const sig = videosRenderSignature(filtered);
    if (sig === lastWatchQueueSig) return;
    lastWatchQueueSig = sig;
    if (videos.length === 0) {
      dom.watchQueueList.replaceChildren(
        el('p', 'empty-state', 'No videos yet. Upload one in Library & Upload.'),
      );
      return;
    }
    if (filtered.length === 0) {
      const activeLabel = storageBadgeInfo(state.storageFilter).label;
      dom.watchQueueList.replaceChildren(
        el('p', 'empty-state', `No videos stored on ${activeLabel} yet.`),
      );
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const video of filtered) {
      const isSelected = state.selectedVideo && state.selectedVideo.id === video.id;
      const item = el('article', `queue-item${isSelected ? ' selected' : ''}`);
      item.addEventListener('mouseenter', () => prefetchVideoManifest(video));
      item.addEventListener('click', () => selectVideo(video.id));

      const thumb = el('div', 'queue-thumb');
      if (video.poster_url && video.status === 'ready') {
        const img = document.createElement('img');
        img.src = stablePosterUrl(video);
        img.alt = 'Poster';
        img.loading = 'lazy';
        img.addEventListener('error', () => {
          posterUrlCache.delete(video.id);
          thumb.replaceChildren(el('span', null, 'READY'));
        });
        thumb.appendChild(img);
      } else {
        thumb.appendChild(el('span', null, video.status.toUpperCase()));
      }

      const meta = el('div', 'queue-meta');
      const displayName = video.title || video.original_filename || video.id;
      meta.appendChild(el('div', 'queue-title', displayName));

      const sub = el('div', 'queue-sub');
      const statusText = video.status === 'processing'
        ? (video.stage_detail ? `${video.progress_pct}% ${video.stage_detail}` : `${video.status} ${video.progress_pct}%`)
        : video.status;
      sub.appendChild(el('span', `status-pill status-${video.status}`, statusText));
      const stBadge = storageBadgeInfo(video.storage_location);
      sub.appendChild(el('span', `storage-badge ${stBadge.className}`, stBadge.shortLabel));
      sub.appendChild(el('span', null, formatDuration(video.duration_secs)));
      if (video.source_width && video.source_height) {
        sub.appendChild(el('span', null, `${video.source_height}p`));
      }
      meta.appendChild(sub);

      item.appendChild(thumb);
      item.appendChild(meta);
      fragment.appendChild(item);
    }

    dom.watchQueueList.replaceChildren(fragment);
  }

  function renderVideoLibrary(videos) {
    const filtered = videos.filter(videoMatchesStorageFilter);
    dom.libraryCount.textContent = state.storageFilter === 'all'
      ? `${videos.length} video${videos.length === 1 ? '' : 's'}`
      : `${filtered.length} of ${videos.length} video${videos.length === 1 ? '' : 's'}`;
    const sig = videosRenderSignature(filtered);
    if (sig === lastLibrarySig) return;
    lastLibrarySig = sig;
    if (videos.length === 0) {
      dom.videoLibraryList.replaceChildren(
        el('p', 'empty-state', 'No videos yet. Drop a file in the Uploader to begin.'),
      );
      return;
    }
    if (filtered.length === 0) {
      const activeLabel = storageBadgeInfo(state.storageFilter).label;
      dom.videoLibraryList.replaceChildren(
        el('p', 'empty-state', `No videos cataloged under ${activeLabel}.`),
      );
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const video of filtered) {
      const isSelected = state.selectedVideo && state.selectedVideo.id === video.id;
      const card = el('article', `video-card${isSelected ? ' selected' : ''}`);
      card.addEventListener('mouseenter', () => prefetchVideoManifest(video));

      const posterBox = el('div', 'poster-box');
      if (video.poster_url && video.status === 'ready') {
        const img = document.createElement('img');
        img.src = stablePosterUrl(video);
        img.alt = 'Video poster';
        img.loading = 'lazy';
        img.addEventListener('error', () => {
          posterUrlCache.delete(video.id);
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

      const stBadge = storageBadgeInfo(video.storage_location);
      titleRow.appendChild(el('span', `storage-badge ${stBadge.className}`, stBadge.label));

      const statusText = video.status === 'processing'
        ? (video.stage_detail ? `${video.progress_pct}% · ${video.stage_detail}` : `${video.status} ${video.progress_pct}%`)
        : video.status;
      titleRow.appendChild(el('span', `status-pill status-${video.status}`, statusText));
      info.appendChild(titleRow);

      const metaLine = el('div', 'video-meta-line');
      const resLabel = video.source_width && video.source_height
        ? `${video.source_width}x${video.source_height}`
        : '—';
      metaLine.appendChild(el('span', null, `ID: ${video.id.slice(0, 13)}…`));
      metaLine.appendChild(el('span', null, `Storage: ${stBadge.label}`));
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
        'btn btn-primary btn-sm',
        video.status === 'ready' ? 'Watch Now' : 'Inspect',
      );
      inspectBtn.type = 'button';
      inspectBtn.addEventListener('click', () => {
        switchTab('watch');
        selectVideo(video.id);
      });
      actions.appendChild(inspectBtn);

      const copyWatchBtn = el('button', 'btn btn-secondary btn-sm', 'Copy Watch Link');
      copyWatchBtn.type = 'button';
      copyWatchBtn.addEventListener('click', () => copyWatchLink(video));
      actions.appendChild(copyWatchBtn);

      const copyHlsBtn = el('button', 'btn btn-ghost btn-sm', 'Copy HLS URL');
      copyHlsBtn.type = 'button';
      copyHlsBtn.addEventListener('click', () => copyUrlToClipboard(video.hls_url, 'HLS URL'));
      actions.appendChild(copyHlsBtn);

      if (video.has_dash && video.dash_url) {
        const copyDashBtn = el('button', 'btn btn-ghost btn-sm', 'Copy DASH');
        copyDashBtn.type = 'button';
        copyDashBtn.addEventListener('click', () => copyUrlToClipboard(video.dash_url, 'DASH URL'));
        actions.appendChild(copyDashBtn);
      }

      const deleteBtn = el('button', 'btn btn-danger btn-sm', 'Delete');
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
      logEvent('ok', `Copied Watch Link: ${redactTokenQuery(watchUrl)}`, 'general');
    } catch {
      logEvent('info', `Watch Link: ${redactTokenQuery(watchUrl)}`, 'general');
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
      logEvent('ok', `Copied ${label}: ${redactTokenQuery(full)}`, 'general');
    } catch {
      logEvent('info', `${label}: ${redactTokenQuery(full)}`, 'general');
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

  let activeSelectionSeq = 0;
  let activeAttachSeq = 0;

  async function selectVideo(videoId, { updateHistory = true } = {}) {
    const selSeq = ++activeSelectionSeq;
    try {
      const res = await apiFetch(`/v1/videos/${encodeURIComponent(videoId)}`);
      if (selSeq !== activeSelectionSeq) return;
      if (!res.ok) {
        const msg = await safeReadErrorMessage(res);
        logEvent('err', `GET /v1/videos/${videoId} -> ${res.status}: ${msg}`, 'error');
        return;
      }
      const video = await res.json();
      if (selSeq !== activeSelectionSeq) return;
      state.selectedVideo = video;
      state.customStreamUrl = '';
      await ensurePlaybackSession(video);
      if (selSeq !== activeSelectionSeq) return;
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
      renderWatchQueue(state.videos);

      if (video.status === 'ready') {
        if (state.protocol === 'dash' && !video.has_dash) {
          state.protocol = 'hls';
        }
        await loadActiveStream();
      } else {
        await destroyPlayers();
        dom.telEngine.textContent = video.status;
        await probeEndpoint(withPlaybackToken(video.hls_url, video.playback_token), {
          label: 'GET master.m3u8',
        });
      }
    } catch (err) {
      logEvent('err', `Inspect failed: ${err.message}`, 'error');
    }
  }

  function renderSelectedVideoDetails(video) {
    const title = video.title || video.original_filename || video.id;
    if (dom.activeVideoTitle) {
      dom.activeVideoTitle.textContent = title;
    }
    const stBadge = storageBadgeInfo(video.storage_location);
    dom.activeVideoSummary.textContent = `${video.id} · storage=${stBadge.label} · status=${video.status} · ${video.source_width || '?'}x${video.source_height || '?'} · ${formatDuration(video.duration_secs)}`;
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
    clearStoryboard();
    state.selectedVideo = null;
    state.customStreamUrl = '';
    if (window.history && typeof window.history.replaceState === 'function' && window.location.search) {
      window.history.replaceState(null, '', window.location.pathname);
    }
    if (dom.activeVideoTitle) {
      dom.activeVideoTitle.textContent = 'Ready to Stream';
    }
    dom.activeVideoSummary.textContent = 'Select a ready video from the queue or paste a stream URL below';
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
    stopFragBottleneckWatchdog();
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
    state.restoreAutoAfterSwitch = false;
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
    const url = !filter
      ? apiUrl(basePath)
      : apiUrl(`${basePath}${basePath.includes('?') ? '&' : '?'}profiles=${encodeURIComponent(filter)}`);
    return withPlaybackToken(url, state.selectedVideo.playback_token);
  }

  // ---------------- Storyboard WebVTT & Scrub Timeline ----------------

  function formatScrubTime(secs) {
    if (!Number.isFinite(secs) || secs < 0) return '0:00';
    const whole = Math.floor(secs);
    const h = Math.floor(whole / 3600);
    const m = Math.floor((whole % 3600) / 60);
    const s = whole % 60;
    if (h > 0) {
      return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
    }
    return `${m}:${String(s).padStart(2, '0')}`;
  }

  function parseVttTimestamp(raw) {
    const clean = (raw || '').trim().replace(',', '.');
    const parts = clean.split(':');
    if (parts.length === 3) {
      const h = Number(parts[0]);
      const m = Number(parts[1]);
      const s = Number(parts[2]);
      return Number.isFinite(h) && Number.isFinite(m) && Number.isFinite(s)
        ? h * 3600 + m * 60 + s
        : NaN;
    }
    if (parts.length === 2) {
      const m = Number(parts[0]);
      const s = Number(parts[1]);
      return Number.isFinite(m) && Number.isFinite(s) ? m * 60 + s : NaN;
    }
    return NaN;
  }

  function parseStoryboardVtt(rawText, vttUrl) {
    const lines = String(rawText || '').replace(/^\uFEFF/, '').split(/\r?\n/);
    const baseVtt = new URL(vttUrl, window.location.origin);
    const cues = [];
    let i = 0;

    while (i < lines.length) {
      const line = lines[i].trim();
      i += 1;
      if (!line || line === 'WEBVTT' || line.startsWith('WEBVTT ') || line.startsWith('WEBVTT\t')) {
        continue;
      }
      if (line === 'NOTE' || line.startsWith('NOTE ') || line.startsWith('NOTE\t')) {
        while (i < lines.length && lines[i].trim() !== '') {
          i += 1;
        }
        continue;
      }
      if (!line.includes('-->')) {
        continue;
      }

      const [startRaw, restRaw] = line.split('-->');
      const endRaw = (restRaw || '').trim().split(/\s+/)[0];
      const start = parseVttTimestamp(startRaw);
      const end = parseVttTimestamp(endRaw);
      if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) {
        continue;
      }

      let payloadLine = '';
      while (i < lines.length) {
        const candidate = lines[i].trim();
        i += 1;
        if (!candidate) break;
        if (!payloadLine) payloadLine = candidate;
      }

      const xywhMatch = payloadLine.match(/^(.+?)#xywh=(\d+),(\d+),(\d+),(\d+)$/i);
      if (!xywhMatch) continue;

      const rawSpriteRef = xywhMatch[1].trim();
      const spriteUrl = /^https?:\/\//i.test(rawSpriteRef)
        ? rawSpriteRef
        : new URL(rawSpriteRef, baseVtt).toString();
      const x = Number.parseInt(xywhMatch[2], 10);
      const y = Number.parseInt(xywhMatch[3], 10);
      const w = Number.parseInt(xywhMatch[4], 10);
      const h = Number.parseInt(xywhMatch[5], 10);
      if (w > 0 && h > 0) {
        cues.push({ start, end, spriteUrl, x, y, w, h });
      }
    }

    return cues;
  }

  function clearStoryboard() {
    state.storyboard.fetchToken += 1;
    state.storyboard.vttUrl = null;
    state.storyboard.cues = [];
    state.storyboard.spriteUrl = null;
    state.storyboard.dragging = false;
    if (state.storyboard.spriteObjectUrl) {
      URL.revokeObjectURL(state.storyboard.spriteObjectUrl);
      state.storyboard.spriteObjectUrl = null;
    }
    if (dom.scrubThumb) {
      dom.scrubThumb.style.backgroundImage = '';
      dom.scrubThumb.style.backgroundPosition = '0px 0px';
    }
    hideScrubTooltip();
    if (dom.scrubBarWrap) {
      dom.scrubBarWrap.classList.add('hidden');
    }
  }

  async function resolveSpriteBackgroundUrl(spriteUrl, token, playbackToken = '') {
    if (!spriteUrl) return '';
    const signedUrl = isApiOriginUrl(spriteUrl)
      ? withPlaybackToken(spriteUrl, playbackToken)
      : spriteUrl;
    if (!state.authToken || !isApiOriginUrl(signedUrl)) {
      return signedUrl;
    }
    try {
      const res = await fetch(signedUrl, {
        headers: authHeaders(),
        credentials: isApiOriginUrl(signedUrl) ? 'include' : 'same-origin',
      });
      if (!res.ok || state.storyboard.fetchToken !== token) return '';
      const blob = await res.blob();
      if (state.storyboard.fetchToken !== token) return '';
      if (state.storyboard.spriteObjectUrl) {
        URL.revokeObjectURL(state.storyboard.spriteObjectUrl);
      }
      const objectUrl = URL.createObjectURL(blob);
      state.storyboard.spriteObjectUrl = objectUrl;
      return objectUrl;
    } catch {
      return '';
    }
  }

  async function loadStoryboardForVideo(video) {
    const rawVttPath = video?.storyboard_vtt_url;
    if (!rawVttPath) {
      clearStoryboard();
      return;
    }

    const vttUrl = withPlaybackToken(apiUrl(rawVttPath), video.playback_token, video.id);
    if (state.storyboard.vttUrl === vttUrl && state.storyboard.cues.length > 0) {
      if (dom.scrubBarWrap) {
        dom.scrubBarWrap.classList.remove('hidden');
      }
      updateScrubBarProgress();
      return;
    }

    clearStoryboard();
    const token = state.storyboard.fetchToken;
    state.storyboard.vttUrl = vttUrl;

    try {
      const fetchOpts = isApiOriginUrl(vttUrl)
        ? { headers: authHeaders(), credentials: 'include' }
        : {};
      const res = await fetch(vttUrl, fetchOpts);
      if (!res.ok || state.storyboard.fetchToken !== token) {
        if (state.storyboard.fetchToken === token) clearStoryboard();
        return;
      }
      const text = await res.text();
      if (state.storyboard.fetchToken !== token) return;

      const cues = parseStoryboardVtt(text, vttUrl);
      if (cues.length === 0) {
        clearStoryboard();
        return;
      }

      const bgUrl = await resolveSpriteBackgroundUrl(
        cues[0].spriteUrl,
        token,
        video.playback_token,
      );
      if (state.storyboard.fetchToken !== token || !bgUrl) {
        if (state.storyboard.fetchToken === token) clearStoryboard();
        return;
      }

      state.storyboard.cues = cues;
      state.storyboard.spriteUrl = bgUrl;
      if (dom.scrubBarWrap) {
        dom.scrubBarWrap.classList.remove('hidden');
      }
      updateScrubBarProgress();
    } catch {
      if (state.storyboard.fetchToken === token) {
        clearStoryboard();
      }
    }
  }

  function resolveStoryboardDuration() {
    const vDur = dom.videoPlayer?.duration;
    if (Number.isFinite(vDur) && vDur > 0) return vDur;
    const cues = state.storyboard.cues;
    if (cues.length > 0 && Number.isFinite(cues[cues.length - 1].end)) {
      return cues[cues.length - 1].end;
    }
    const metaDur = state.selectedVideo?.duration_secs;
    return Number.isFinite(metaDur) && metaDur > 0 ? metaDur : 0;
  }

  function findStoryboardCueAt(timeSecs) {
    const cues = state.storyboard.cues;
    if (!cues.length) return null;
    for (const cue of cues) {
      if (timeSecs >= cue.start && timeSecs < cue.end) {
        return cue;
      }
    }
    if (timeSecs >= cues[cues.length - 1].start) {
      return cues[cues.length - 1];
    }
    return cues[0];
  }

  function updateScrubBarProgress() {
    if (!dom.scrubBarWrap || dom.scrubBarWrap.classList.contains('hidden')) return;
    const duration = resolveStoryboardDuration();
    const current = Math.max(0, dom.videoPlayer?.currentTime || 0);
    const pct = duration > 0 ? Math.min(100, Math.max(0, (current / duration) * 100)) : 0;

    if (dom.scrubProgress) {
      dom.scrubProgress.style.width = `${pct.toFixed(2)}%`;
    }
    if (dom.scrubCurrentTime) {
      dom.scrubCurrentTime.textContent = formatScrubTime(current);
    }
    if (dom.scrubDurationTime) {
      dom.scrubDurationTime.textContent = formatScrubTime(duration);
    }
    if (dom.scrubTrack) {
      dom.scrubTrack.setAttribute('aria-valuenow', String(Math.round(pct)));
    }
    if (dom.scrubBuffer && duration > 0) {
      const bufEnd = current + getBufferedAheadSeconds(dom.videoPlayer);
      const bufPct = Math.min(100, Math.max(pct, (bufEnd / duration) * 100));
      dom.scrubBuffer.style.width = `${bufPct.toFixed(2)}%`;
    }
  }

  function hideScrubTooltip() {
    if (dom.scrubTooltip) dom.scrubTooltip.classList.add('hidden');
    if (dom.scrubHoverIndicator) dom.scrubHoverIndicator.classList.add('hidden');
  }

  function handleScrubPointer(clientX, seekVideo) {
    if (!dom.scrubTrack || !dom.scrubBarWrap || state.storyboard.cues.length === 0) return;
    const trackRect = dom.scrubTrack.getBoundingClientRect();
    if (trackRect.width <= 0) return;

    const ratio = Math.min(1, Math.max(0, (clientX - trackRect.left) / trackRect.width));
    const duration = resolveStoryboardDuration();
    if (duration <= 0) return;

    const targetTime = ratio * duration;
    const cue = findStoryboardCueAt(targetTime);
    if (!cue) return;

    if (dom.scrubHoverIndicator) {
      dom.scrubHoverIndicator.style.left = `${(ratio * 100).toFixed(3)}%`;
      dom.scrubHoverIndicator.classList.remove('hidden');
    }

    if (dom.scrubThumb) {
      dom.scrubThumb.style.width = `${cue.w}px`;
      dom.scrubThumb.style.height = `${cue.h}px`;
      const safeBgUrl = sanitizeMediaCssUrl(state.storyboard.spriteUrl || cue.spriteUrl);
      dom.scrubThumb.style.backgroundImage = safeBgUrl ? `url("${safeBgUrl}")` : 'none';
      dom.scrubThumb.style.backgroundPosition = `-${cue.x}px -${cue.y}px`;
    }
    if (dom.scrubTooltipTime) {
      dom.scrubTooltipTime.textContent = formatScrubTime(targetTime);
    }
    if (dom.scrubTooltip) {
      dom.scrubTooltip.classList.remove('hidden');
      const wrapRect = dom.scrubBarWrap.getBoundingClientRect();
      const tooltipHalf = Math.max(cue.w / 2 + 8, dom.scrubTooltip.offsetWidth / 2);
      const rawLeft = clientX - wrapRect.left;
      const clampedLeft = Math.min(
        Math.max(tooltipHalf, rawLeft),
        Math.max(tooltipHalf, wrapRect.width - tooltipHalf),
      );
      dom.scrubTooltip.style.left = `${clampedLeft.toFixed(1)}px`;
    }

    if (seekVideo && dom.videoPlayer && Number.isFinite(targetTime)) {
      dom.videoPlayer.currentTime = targetTime;
      updateScrubBarProgress();
    }
  }

  async function loadActiveStream() {
    if (state.customStreamUrl) {
      clearStoryboard();
      await playCustomStreamUrl(state.customStreamUrl, { preserveProtocol: true });
      return;
    }

    const video = state.selectedVideo;
    if (!video || video.status !== 'ready') return;

    await ensurePlaybackSession(video);
    await destroyPlayers();
    dom.protoHlsBtn.classList.toggle('active', state.protocol === 'hls');
    dom.protoDashBtn.classList.toggle('active', state.protocol === 'dash');

    loadStoryboardForVideo(video);

    if (state.protocol === 'dash') {
      const mpdUrl = withPlaybackToken(
        apiUrl(video.dash_url || `/streams/${video.id}/manifest.mpd`),
        video.playback_token,
        video.id,
      );
      await attachShakaDash(mpdUrl);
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
    const customSeq = ++activeSelectionSeq;
    if (window.history && typeof window.history.replaceState === 'function' && window.location.search) {
      window.history.replaceState(null, '', window.location.pathname);
    }
    renderVideoLibrary(state.videos);
    renderWatchQueue(state.videos);

    dom.selectedVideoLinks.hidden = true;
    if (dom.activeVideoTitle) {
      dom.activeVideoTitle.textContent = 'Custom Stream';
    }
    dom.activeVideoSummary.textContent = redactTokenQuery(resolvedUrl);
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
    if (customSeq !== activeSelectionSeq) return;
    clearStoryboard();
    switchTab('watch');
    logEvent('info', `Loading custom ${state.protocol.toUpperCase()} stream: ${redactTokenQuery(resolvedUrl)}`, 'network');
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
    const attachSeq = ++activeAttachSeq;
    if (dom.profilesFeedback) {
      dom.profilesFeedback.textContent = '';
    }

    if (isApiOriginUrl(streamUrl)) {
      try {
        const probeRes = await fetch(streamUrl, { headers: authHeaders() });
        if (attachSeq !== activeAttachSeq) return;
        if (!probeRes.ok) {
          const msg = await safeReadErrorMessage(probeRes);
          if (attachSeq !== activeAttachSeq) return;
          if (dom.profilesFeedback) {
            dom.profilesFeedback.textContent = `HTTP ${probeRes.status}: ${msg}`;
          }
          logEvent('err', `HLS manifest ${redactTokenQuery(streamUrl)} -> ${probeRes.status}: ${msg}`, 'error');
          return;
        }
      } catch (err) {
        if (attachSeq !== activeAttachSeq) return;
        if (dom.profilesFeedback) {
          dom.profilesFeedback.textContent = `Fetch error: ${err.message}`;
        }
        logEvent('err', `HLS manifest check failed: ${err.message}`, 'error');
        return;
      }
    }

    if (window.Hls && window.Hls.isSupported()) {
      const initialBandwidthBps = getInitialBandwidthBps();
      const sendAuth = Boolean(state.authToken && isApiOriginUrl(streamUrl));
      let abrPolicy = {
        default_bandwidth_bps: initialBandwidthBps,
        min_payload_sample_bytes: 65536,
        min_buffer_secs: 4,
        max_buffer_secs: 18,
      };
      if (state.selectedVideo && state.selectedVideo.id) {
        try {
          const ctrl = new AbortController();
          const timer = setTimeout(() => ctrl.abort(), 500);
          const abrRes = await apiFetch(
            withPlaybackToken(
              `/v1/videos/${encodeURIComponent(state.selectedVideo.id)}/abr-config`,
              state.selectedVideo.playback_token,
            ),
            { signal: ctrl.signal }
          );
          clearTimeout(timer);
          if (attachSeq !== activeAttachSeq) return;
          if (abrRes && abrRes.ok) {
            abrPolicy = await abrRes.json();
            if (attachSeq !== activeAttachSeq) return;
          }
        } catch {
          // Non-fatal: proceed immediately with local default ABR policy.
        }
      }
      if (attachSeq !== activeAttachSeq) return;
      const engineCfg =
        window.StreamAbrEngine && typeof window.StreamAbrEngine.createAbrHlsConfig === 'function'
          ? window.StreamAbrEngine.createAbrHlsConfig(
              abrPolicy,
              window.Hls,
              window.sessionStorage,
              window.performance
            )
          : {};
      const { _abrEstimator: _unusedEst, ...hlsAbrOverrides } = engineCfg;

      const hls = new window.Hls({
        enableWorker: true,
        autoStartLoad: false,
        startLevel: -1,
        testBandwidth: false,
        abrEwmaDefaultEstimate: initialBandwidthBps,
        abrEwmaFastVoD: 2.0,
        abrEwmaSlowVoD: 6.0,
        abrEwmaFastLive: 2.0,
        abrEwmaSlowLive: 6.0,
        abrBandWidthFactor: 0.90,
        abrBandWidthUpFactor: 0.85,
        abrMaxWithRealBitrate: true,
        capLevelToPlayerSize: false,
        maxBufferLength: 18,
        maxMaxBufferLength: 30,
        backBufferLength: 30,
        maxBufferSize: 40 * 1000 * 1000,
        startFragPrefetch: false,
        ...hlsAbrOverrides,
        xhrSetup: (xhr, url) => {
          const sameApi = !url || isApiOriginUrl(url);
          if (sameApi && hasActivePlaybackCookie(state.selectedVideo?.id)) {
            xhr.withCredentials = true;
          }
          if (sendAuth && sameApi) {
            xhr.setRequestHeader('Authorization', `Bearer ${state.authToken}`);
          }
        },
      });
      state.hls = hls;
      state.pendingSwitchReason = 'initial';
      state.restoreAutoAfterSwitch = false;
      state.hlsPrevLevelIndex = -1;
      dom.telEngine.textContent = 'hls.js';
      dom.qualityHud.classList.remove('hidden');

      hls.on(window.Hls.Events.MANIFEST_PARSED, (_evt, data) => {
        const levels = data.levels || hls.levels || [];
        populateHlsQualitySelector(levels);

        const plan = resolveOptimisticStartLevel(levels, dom.videoPlayer);
        if (plan.startIndex >= 0 && levels[plan.startIndex]) {
          if (hls.config) {
            hls.config.abrEwmaDefaultEstimate = plan.seededBwBps;
          }
          hls.startLevel = plan.startIndex;
          hls.nextLevel = plan.startIndex;
          hls.loadLevel = plan.startIndex;
          state.restoreAutoAfterSwitch = true;
          state.activeQualityValue = String(plan.startIndex);
          state.pendingSwitchReason = `start-${plan.reason}`;
        }

        const chosenRung = formatRungShort(levels[plan.startIndex], plan.startIndex);
        const rungsDesc = levels.map((l, i) => formatRungShort(l, i)).join(', ') || 'none';
        logEvent(
          'ok',
          `MANIFEST_PARSED (${levels.length} rungs: ${rungsDesc}; deviceCap<=${plan.capHeight}p, strategy=${plan.reason}, start=${chosenRung}, seedBw=${formatBitrate(plan.seededBwBps)})`,
          'abr',
        );
        updateQualityUi();
        hls.startLoad(-1);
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

        // Re-arm automatic bidirectional switching once optimistic start or bottleneck rescue locks fragment 0.
        if (state.restoreAutoAfterSwitch && state.selectedQualityValue === '-1') {
          state.restoreAutoAfterSwitch = false;
          hls.nextLevel = -1;
        }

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
        startFragBottleneckWatchdog(hls, frag);
        logEvent('info', `FRAG_LOADING ${rung} sn=${sn} (${filename})`, 'network');
      });

      hls.on(window.Hls.Events.FRAG_LOAD_PROGRESS, (_evt, data) => {
        const stats = data?.stats || {};
        if (Number.isFinite(stats.loaded)) {
          state.fragGuard.bytesLoaded = stats.loaded;
        }
        if (Number.isFinite(stats.total) && stats.total > 0) {
          state.fragGuard.bytesTotal = stats.total;
        }
      });

      hls.on(window.Hls.Events.FRAG_BUFFERED, (_evt, data) => {
        stopFragBottleneckWatchdog();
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
        const tpMbps = throughputBps > 0 ? formatBitrate(throughputBps) : '—';
        const ewmaMbps = formatBitrate(updatedEwmaBps);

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
        stopFragBottleneckWatchdog();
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
      logEvent('ok', `Attached native HLS stream: ${redactTokenQuery(streamUrl)}`, 'abr');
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
    const attachSeq = ++activeAttachSeq;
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

    const deviceCapHeight = getDeviceViewportCapHeight(dom.videoPlayer);
    const initialBandwidthBps = getInitialBandwidthBps();
    const player = new window.shaka.Player();
    await player.attach(dom.videoPlayer);
    if (attachSeq !== activeAttachSeq) {
      await player.destroy().catch(() => {});
      return;
    }
    player.configure({
      streaming: {
        bufferingGoal: 18,
        rebufferingGoal: 2,
        bufferBehind: 30,
      },
      abr: {
        enabled: true,
        defaultBandwidthEstimate: initialBandwidthBps,
        switchInterval: 2,
        bandwidthDowngradeTarget: 0.90,
        bandwidthUpgradeTarget: 0.80,
      },
      restrictions: {
        maxHeight: deviceCapHeight,
      },
    });
    state.shaka = player;
    state.pendingSwitchReason = 'initial';
    state.shakaPrevTrackId = null;
    dom.telEngine.textContent = 'shaka-player (DASH)';
    dom.qualityHud.classList.remove('hidden');

    const sendCookie = hasActivePlaybackCookie(state.selectedVideo?.id);
    if ((state.authToken || sendCookie) && isApiOriginUrl(mpdUrl)) {
      player.getNetworkingEngine().registerRequestFilter((_type, request) => {
        const uri = request.uris?.[0];
        if (!uri || isApiOriginUrl(uri)) {
          if (sendCookie) {
            request.allowCrossSiteCredentials = true;
          }
          if (state.authToken) {
            request.headers.Authorization = `Bearer ${state.authToken}`;
          }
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
      if (attachSeq !== activeAttachSeq) return;
      const tracks = player.getVariantTracks();
      populateShakaQualitySelector(tracks);
      const active = tracks.find((t) => t.active);
      if (active) {
        state.activeQualityValue = String(active.id);
      }
      logEvent(
        'ok',
        `Loaded DASH MPD (${tracks.length} tracks; deviceCap<=${deviceCapHeight}p, seedBw=${formatBitrate(initialBandwidthBps)})`,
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
    stopFragBottleneckWatchdog();

    if (state.hls) {
      const level = Number.parseInt(normalizedVal, 10);
      if (Number.isNaN(level) || level === -1) {
        state.pendingSwitchReason = 'abr';
        state.restoreAutoAfterSwitch = false;
        state.hls.currentLevel = -1;
        state.hls.nextLevel = -1;
        logEvent('info', '[ABR] Switched to Auto (ABR)', 'abr');
      } else {
        const lvl = state.hls.levels[level];
        const rungLabel = formatRungShort(lvl, level);
        state.pendingSwitchReason = 'manual';
        state.restoreAutoAfterSwitch = false;
        state.hls.currentLevel = level;
        state.hls.nextLevel = level;
        logEvent('info', `[ABR] Manual switch -> ${rungLabel}`, 'abr');
      }
    } else if (state.shaka) {
      if (normalizedVal === '-1') {
        state.pendingSwitchReason = 'abr';
        state.shaka.configure({
          abr: { enabled: true },
          restrictions: { maxHeight: getDeviceViewportCapHeight(dom.videoPlayer) },
        });
        logEvent('info', '[ABR] Switched to Auto (ABR)', 'abr');
      } else {
        const trackId = Number.parseInt(normalizedVal, 10);
        const track = state.shaka.getVariantTracks().find((t) => t.id === trackId);
        if (track) {
          state.pendingSwitchReason = 'manual';
          state.shaka.configure({
            abr: { enabled: false },
            restrictions: { maxHeight: Infinity },
          });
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
    let width = 0;
    let bitrate = 0;

    if (state.hls) {
      const idx = state.hls.currentLevel >= 0 ? state.hls.currentLevel : state.hls.loadLevel;
      if (idx >= 0) {
        activeValue = String(idx);
        const lvl = state.hls.levels[idx];
        if (lvl) {
          height = Number(lvl.height) || 0;
          width = Number(lvl.width) || 0;
          bitrate = Number(lvl.bitrate) || 0;
        }
      }
    } else if (state.shaka) {
      const active = state.shaka.getVariantTracks().find((t) => t.active);
      if (active) {
        activeValue = String(active.id);
        height = Number(active.height) || 0;
        width = Number(active.width) || 0;
        bitrate = Number(active.bandwidth) || 0;
      }
    }

    if (!height && dom.videoPlayer?.videoHeight) {
      height = dom.videoPlayer.videoHeight;
      width = dom.videoPlayer.videoWidth || 0;
    }

    return { isAuto, activeValue, height, width, bitrate };
  }

  function updateQualityUi() {
    const { isAuto, activeValue, height, width, bitrate } = getActiveStreamMetrics();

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

    const bufferedAhead = getBufferedAheadSeconds(dom.videoPlayer);
    if (dom.qualityHud && !dom.qualityHud.classList.contains('hidden')) {
      const resLabel = height > 0 ? `${height}p` : 'ABR';
      const modeLabel = isAuto ? 'Auto' : 'Manual';
      const brLabel = bitrate > 0 ? formatBitrate(bitrate) : '—';
      dom.qualityHudPrimary.textContent = `${resLabel} · ${modeLabel}`;
      dom.qualityHudSecondary.textContent = `${brLabel} · Buf ${bufferedAhead.toFixed(1)}s`;
    }

    if (state.statsVisible && dom.nerdVideoId) {
      const conn = getConnectionHint();
      const dpr = Math.min(window.devicePixelRatio || 1, 2);
      const vpW = dom.videoPlayer?.clientWidth || 0;
      const vpH = dom.videoPlayer?.clientHeight || 0;
      dom.nerdVideoId.textContent = state.selectedVideo?.id || (state.customStreamUrl ? 'custom' : '—');
      dom.nerdViewport.textContent = `${vpW}x${vpH} @${dpr}x / stream ${width || '?'}x${height || '?'}`;
      dom.nerdQuality.textContent = `${height ? `${height}p` : '—'} (${isAuto ? 'Auto' : 'Manual'}) · ${formatBitrate(bitrate)}`;
      dom.nerdConnection.textContent = `${conn.effectiveType}${conn.saveData ? ' (saveData)' : ''}`;
      dom.nerdBandwidth.textContent = `${formatBitrate(getInitialBandwidthBps())} (seed/EWMA)`;
      dom.nerdBuffer.textContent = `${bufferedAhead.toFixed(2)} s`;
      if (typeof dom.videoPlayer?.getVideoPlaybackQuality === 'function') {
        const q = dom.videoPlayer.getVideoPlaybackQuality();
        dom.nerdFrames.textContent = `${q.droppedVideoFrames} / ${q.totalVideoFrames}`;
      }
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
    updateScrubBarProgress();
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

  function updateTranscodeProgress(stageText, pct, status = '') {
    const safePct = Math.max(0, Math.min(100, Math.round(pct || 0)));
    dom.transcodeStageLabel.textContent = `Transcode Pipeline: ${stageText}`;
    dom.transcodePctLabel.textContent = `${safePct}%`;
    dom.transcodeProgressBar.style.width = `${safePct}%`;

    if (dom.pipelineStepper && window.StreamUploadManager) {
      const activeIdx = window.StreamUploadManager.computePipelineStepIndex(
        status || (safePct >= 100 ? 'ready' : 'processing'),
        stageText,
        safePct,
      );
      const isFailed = String(status || stageText).toLowerCase().includes('fail');
      dom.pipelineStepper.querySelectorAll('.step-pill').forEach((pill) => {
        const idx = Number(pill.dataset.step);
        pill.classList.remove('done', 'active', 'failed');
        if (isFailed && idx === activeIdx) {
          pill.classList.add('failed');
        } else if (idx < activeIdx || (activeIdx === 5 && idx === 5 && safePct >= 100)) {
          pill.classList.add('done');
        } else if (idx === activeIdx) {
          pill.classList.add('active');
        }
      });
    }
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
      logEvent('ok', `OPTIONS /v1/videos -> ${res.status} (tus-version=${tusVer}, ext=${tusExt}, max=${tusMax})`, 'network');
    } catch (err) {
      logEvent('err', `OPTIONS /v1/videos failed: ${err.message}`, 'error');
    }
  }

  async function computeFileFingerprint(file) {
    const SLICE_BYTES = 4 * 1024 * 1024;
    const head = await file.slice(0, Math.min(SLICE_BYTES, file.size)).arrayBuffer();
    const tailStart = Math.max(0, file.size - SLICE_BYTES);
    const tail = tailStart > 0 ? await file.slice(tailStart, file.size).arrayBuffer() : new ArrayBuffer(0);
    const metaBytes = new TextEncoder().encode(`${file.name}:${file.size}:${file.lastModified || 0}:`);
    const combined = new Uint8Array(metaBytes.length + head.byteLength + tail.byteLength);
    combined.set(metaBytes, 0);
    combined.set(new Uint8Array(head), metaBytes.length);
    combined.set(new Uint8Array(tail), metaBytes.length + head.byteLength);

    if (typeof crypto !== 'undefined' && crypto.subtle && typeof crypto.subtle.digest === 'function') {
      const digest = await crypto.subtle.digest('SHA-256', combined);
      return Array.from(new Uint8Array(digest))
        .map((b) => b.toString(16).padStart(2, '0'))
        .join('');
    }
    // Non-HTTPS fallback deterministic fingerprint using 2 independent 32-bit FNV-1a lanes.
    let h1 = 0x811c9dc5;
    let h2 = 0x01000193;
    for (let i = 0; i < combined.length; i++) {
      h1 ^= combined[i];
      h1 = Math.imul(h1, 0x01000193) >>> 0;
      h2 ^= combined[combined.length - 1 - i];
      h2 = Math.imul(h2, 0x85ebca6b) >>> 0;
    }
    return `fnv-${file.size}-${h1.toString(16)}-${h2.toString(16)}`;
  }

  async function startUpload() {
    const file = state.upload.file;
    if (!file) return;

    stopTranscodePolling();
    updateTranscodeProgress('waiting for upload', 0);

    const payload = { filename: file.name, size_bytes: file.size };
    const title = dom.uploadTitleInput.value.trim();
    const webhook = dom.uploadWebhookInput.value.trim();
    const storageTarget = dom.uploadStorageSelect ? dom.uploadStorageSelect.value : 'auto';
    if (title) payload.title = title;
    if (webhook) payload.webhook_url = webhook;
    if (storageTarget && storageTarget !== 'auto') {
      payload.storage_target = storageTarget;
    }

    const mode = dom.uploadModeSelect.value;
    if (mode === 'presigned') {
      payload.upload_strategy = 'presigned';
    } else if (mode === 'multipart_presigned') {
      payload.upload_strategy = 'multipart_presigned';
    }
    state.upload.paused = false;
    state.upload.inFlight = true;
    updateUploadButtons();

    try {
      updateUploadProgress(0, file.size, 'Computing upload fingerprint for resumption…');
      payload.upload_fingerprint = await computeFileFingerprint(file);

      updateUploadProgress(0, file.size, 'Creating video session (POST /v1/videos)…');
      const createHeaders = {
        'Content-Type': 'application/json',
        'Upload-Length': String(file.size),
      };
      if (mode !== 'presigned' && mode !== 'multipart_presigned') {
        createHeaders['Tus-Resumable'] = TUS_VERSION;
      }
      const createRes = await apiFetch('/v1/videos', {
        method: 'POST',
        headers: createHeaders,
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
      state.upload.offset = Number(created.upload_offset || 0);
      state.upload.totalBytes = file.size;

      if (created.resumed) {
        updateUploadProgress(
          state.upload.offset,
          file.size,
          `Resuming interrupted upload from ${state.upload.offset} bytes…`
        );
        logEvent('ok', `Resumed upload ${created.upload_id} for video ${created.video_id} at ${state.upload.offset}/${file.size} bytes`, 'network');
      } else {
        logEvent('ok', `Created video ${created.video_id} (upload ${created.upload_id}, method=${created.upload_method || mode}, storage=${created.storage_location})`, 'network');
      }

      if (created.upload_method === 'multipart_presigned' && created.parts_url) {
        await uploadViaMultipartPresigned(created, file);
      } else if (mode === 'presigned' && created.presigned_put) {
        await uploadViaPresignedPut(created, file);
      } else if (mode === 'put' && !created.resumed) {
        await uploadViaSinglePut(state.upload.uploadUrl, file, created.video_id);
      } else {
        await runTusChunkLoop();
      }
    } catch (err) {
      if (err.name === 'AbortError' || state.upload.paused) {
        updateUploadProgress(state.upload.offset, file.size, 'Paused');
        logEvent('warn', `Upload paused at offset ${state.upload.offset} bytes`, 'network');
      } else {
        updateUploadProgress(state.upload.offset, file.size, `Error: ${err.message}`);
        logEvent('err', `Upload failed: ${err.message}`, 'error');
      }
      state.upload.inFlight = false;
      updateUploadButtons();
    }
  }

  async function reportClientUploadProgress(uploadId, receivedBytes, progressPct, stageDetail) {
    if (!uploadId) return;
    await apiFetch(`/v1/uploads/${encodeURIComponent(uploadId)}/progress`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        received_bytes: receivedBytes,
        progress_pct: progressPct,
        stage_detail: stageDetail,
      }),
    });
  }

  async function uploadViaMultipartPresigned(created, file) {
    const selectedChunk = Number(dom.chunkSizeSelect?.value || (8 * 1024 * 1024));
    const PART_BYTES = Math.max(5 * 1024 * 1024, selectedChunk);
    const controller = new AbortController();
    state.upload.abortController = controller;
    const result = await window.StreamUploadManager.uploadMultipartPartsConcurrently({
      file,
      created,
      partBytes: PART_BYTES,
      concurrency: 4,
      maxAttemptsPerPart: 3,
      apiFetchFn: apiFetch,
      signal: controller.signal,
      putPartFn: (target, blob, opts = {}) => fetch(target.url, {
        method: target.method || 'PUT',
        headers: target.headers || {},
        body: blob,
        signal: opts.signal,
      }),
      onProgress: (uploadedBytes, totalBytes, label) => {
        state.upload.offset = uploadedBytes;
        updateUploadProgress(uploadedBytes, totalBytes, label);
      },
      reportProgressFn: (bytes, pct, stage) =>
        reportClientUploadProgress(created.upload_id, bytes, pct, stage),
      isPausedFn: () => Boolean(state.upload.paused),
    });

    const completePath = created.complete_url || `/v1/uploads/${created.upload_id}/complete`;
    const compRes = await apiFetch(completePath, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ parts: result.parts }),
    });
    if (!compRes.ok) {
      const msg = await safeReadErrorMessage(compRes);
      throw new Error(`Complete multipart failed (${compRes.status}): ${msg}`);
    }
    window.StreamUploadManager?.clearPersistedUploadParts?.(created.upload_id);
    state.upload.inFlight = false;
    updateUploadButtons();
    updateUploadProgress(file.size, file.size, 'Upload queued for processing');
    logEvent('ok', `Multipart presigned upload (${result.totalParts} parts, 4x parallel) completed for ${created.video_id}`, 'network');
    beginTranscodeTracking(created.video_id);
  }

  function uploadViaPresignedPut(created, file) {
    return new Promise((resolve, reject) => {
      const target = created.presigned_put;
      const xhr = new XMLHttpRequest();
      let lastReportAt = 0;
      let lastReportedPct = -10;
      state.upload.xhr = xhr;
      xhr.open(target.method || 'PUT', target.url, true);
      if (target.headers && typeof target.headers === 'object') {
        for (const [k, v] of Object.entries(target.headers)) {
          const lower = k.toLowerCase();
          if (lower === 'host' || lower === 'content-length') continue;
          xhr.setRequestHeader(k, v);
        }
      }

      xhr.upload.onprogress = (evt) => {
        if (evt.lengthComputable) {
          updateUploadProgress(evt.loaded, evt.total, 'Direct presigned PUT to bucket…');
          const pct = evt.total > 0 ? Math.min(100, Math.round((evt.loaded / evt.total) * 100)) : 0;
          const now = Date.now();
          if ((now - lastReportAt) >= 1500 || (pct - lastReportedPct) >= 5) {
            lastReportAt = now;
            lastReportedPct = pct;
            reportClientUploadProgress(created.upload_id, evt.loaded, pct, 'presigned_put').catch(() => {});
          }
        }
      };

      xhr.onload = async () => {
        state.upload.xhr = null;
        if (xhr.status >= 200 && xhr.status < 300) {
          try {
            updateUploadProgress(file.size, file.size, 'Finalizing presigned upload…');
            const completePath = created.complete_url || `/v1/uploads/${created.upload_id}/complete`;
            const compRes = await apiFetch(completePath, { method: 'POST' });
            if (!compRes.ok) {
              const msg = await safeReadErrorMessage(compRes);
              throw new Error(`POST ${completePath} -> ${compRes.status}: ${msg}`);
            }
            state.upload.inFlight = false;
            updateUploadProgress(file.size, file.size, 'Direct upload complete (queued)');
            logEvent('ok', `Direct presigned PUT + complete_upload succeeded for ${created.video_id}`, 'network');
            updateUploadButtons();
            beginTranscodeTracking(created.video_id);
            resolve();
          } catch (err) {
            state.upload.inFlight = false;
            reject(err);
          }
        } else {
          state.upload.inFlight = false;
          reject(new Error(`Direct presigned PUT -> ${xhr.status}: ${xhr.responseText || 'upload rejected'}`));
        }
      };

      xhr.onerror = () => {
        state.upload.xhr = null;
        state.upload.inFlight = false;
        reject(new Error('Direct presigned PUT blocked (check bucket CORS allows PUT from this origin, or use Single PUT / tus fallback)'));
      };
      xhr.onabort = () => {
        state.upload.xhr = null;
        state.upload.inFlight = false;
        reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }));
      };

      xhr.send(file);
    });
  }

  function uploadViaSinglePut(uploadUrl, file, videoId) {
    return new Promise((resolve, reject) => {
      const targetUrl = apiUrl(uploadUrl);
      const xhr = new XMLHttpRequest();
      state.upload.xhr = xhr;
      xhr.open('PUT', targetUrl, true);
      xhr.setRequestHeader('Content-Type', file.type || 'application/octet-stream');
      if (state.authToken && isApiOriginUrl(targetUrl)) {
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
          logEvent('ok', `PUT ${redactTokenQuery(uploadUrl)} -> ${xhr.status} OK`, 'network');
          updateUploadButtons();
          beginTranscodeTracking(videoId);
          resolve();
        } else {
          reject(new Error(`PUT ${redactTokenQuery(uploadUrl)} -> ${xhr.status}: ${xhr.responseText}`));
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
          logEvent('warn', `PATCH 409 Conflict — recovering server offset ${serverOffset}`, 'network');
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
      logEvent('info', `PATCH ${state.upload.uploadUrl} -> ${patchRes.status} (offset=${state.upload.offset}/${file.size})`, 'network');
    } while (state.upload.offset < file.size);

    state.upload.inFlight = false;
    state.upload.paused = false;
    updateUploadButtons();
    logEvent('ok', `tus upload finished for video ${state.upload.videoId}`, 'network');
    beginTranscodeTracking(state.upload.videoId);
  }

  function pauseUpload() {
    if (!state.upload.inFlight) return;
    state.upload.paused = true;
    if (state.upload.abortController) {
      state.upload.abortController.abort();
    }
    if (state.upload.xhr) {
      state.upload.xhr.abort();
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
      logEvent('ok', `HEAD ${state.upload.uploadUrl} -> offset=${state.upload.offset}/${lenHdr}`, 'network');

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
      logEvent('err', `Resume failed: ${err.message}`, 'error');
    }
  }

  function resetUploadTester() {
    if (state.upload.abortController) {
      state.upload.abortController.abort();
    }
    if (state.upload.xhr) {
      state.upload.xhr.abort();
    }
    if (state.upload.uploadId) {
      window.StreamUploadManager?.clearPersistedUploadParts?.(state.upload.uploadId);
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
          const stageLabel = accepted.stage_detail ? `${accepted.status || 'processing'}: ${accepted.stage_detail}` : (accepted.status || 'processing');
          updateTranscodeProgress(`${stageLabel} (202 Retry-After: ${retryAfter}s)`, pct, accepted.status || 'processing');
          logEvent('info', `GET /streams/${videoId}/master.m3u8 -> 202 (${stageLabel}, ${pct}%)`, 'network');
        }

        if (metaRes.ok) {
          const video = await metaRes.json();
          if (video.status === 'ready') {
            updateTranscodeProgress('ready', 100, 'ready');
            logEvent('ok', `Video ${videoId} is READY — loading player`, 'general');
            await pollSystemState(false);
            switchTab('watch');
            await selectVideo(videoId);
            return;
          }
          if (video.status === 'failed') {
            updateTranscodeProgress(`failed: ${video.error_message || 'unknown error'}`, video.progress_pct, 'failed');
            logEvent('err', `Video ${videoId} transcode FAILED: ${video.error_message || 'unknown'}`, 'error');
            await pollSystemState(false);
            return;
          }
          const stageText = video.stage_detail ? `${video.status}: ${video.stage_detail}` : video.status;
          updateTranscodeProgress(stageText, video.progress_pct, video.status);
        } else if (metaRes.status === 404) {
          updateTranscodeProgress('deleted / cancelled', 0);
          return;
        }
      } catch (err) {
        logEvent('warn', `Transcode poll error: ${err.message}`, 'network');
      }

      state.transcodePollTimer = setTimeout(tick, 1500);
    };

    tick();
  }

  // ---------------- HTTP Protocol & 206 Range Probe Console ----------------

  async function probeEndpoint(path, { rangeHeader = null, label = path } = {}) {
    const url = apiUrl(path);
    dom.probeUrl.textContent = redactTokenQuery(url);
    try {
      const baseHeaders = rangeHeader ? { Range: rangeHeader } : {};
      const headers = isApiOriginUrl(url) ? authHeaders(baseHeaders) : baseHeaders;
      const res = await fetch(url, { headers });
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
      logEvent(logLevel, `${redactTokenQuery(label)} -> HTTP ${res.status}${rangeHeader ? ` [${rangeHeader}]` : ''}`, 'network');
    } catch (err) {
      dom.probeStatus.textContent = 'Network Error';
      dom.probePreview.textContent = err.message;
      logEvent('err', `${redactTokenQuery(label)} failed: ${err.message}`, 'error');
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

  function parseByterangeSpec(rawSpec) {
    if (!rawSpec) return null;
    const match = String(rawSpec).trim().match(/^(\d+)(?:@(\d+))?$/);
    if (!match) return null;
    const len = Number.parseInt(match[1], 10);
    const offset = match[2] !== undefined ? Number.parseInt(match[2], 10) : 0;
    if (!Number.isFinite(len) || len <= 0 || !Number.isFinite(offset) || offset < 0) {
      return null;
    }
    return `bytes=${offset}-${offset + len - 1}`;
  }

  async function resolveFirstSegmentTarget(kind) {
    const video = state.selectedVideo;
    if (!video) return null;

    let playlistRel = video.renditions?.[0]?.playlist_key
      ? video.renditions[0].playlist_key.replace(/^videos\/[^/]+\/cmaf\//, '')
      : null;

    if (!playlistRel) {
      const masterRes = await apiFetch(withPlaybackToken(video.hls_url, video.playback_token));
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
      const mediaRes = await apiFetch(
        withPlaybackToken(`/streams/${encodeURIComponent(video.id)}/${playlistRel}`, video.playback_token),
      );
      if (mediaRes.ok) {
        const mediaText = await mediaRes.text();
        if (kind === 'init') {
          const mapLine = mediaText
            .split(/\r?\n/)
            .map((l) => l.trim())
            .find((l) => l.startsWith('#EXT-X-MAP:'));
          const mapMatch = mapLine?.match(/URI="([^"]+)"/);
          if (mapMatch) {
            const uri = mapMatch[1];
            const brMatch = mapLine.match(/BYTERANGE="([^"]+)"/);
            const rangeHeader = parseByterangeSpec(brMatch?.[1]) || 'bytes=0-511';
            const url = /^https?:\/\//i.test(uri)
              ? uri
              : withPlaybackToken(
                  `/streams/${encodeURIComponent(video.id)}/${relDir}/${uri.replace(/^\.\//, '')}`,
                  video.playback_token,
                );
            return { url, rangeHeader };
          }
        } else {
          let pendingByterange = null;
          for (const rawLine of mediaText.split(/\r?\n/)) {
            const line = rawLine.trim();
            if (!line) continue;
            if (line.startsWith('#EXT-X-BYTERANGE:')) {
              pendingByterange = line.slice('#EXT-X-BYTERANGE:'.length).trim();
              continue;
            }
            if (!line.startsWith('#')) {
              const rangeHeader = parseByterangeSpec(pendingByterange) || 'bytes=0-511';
              const url = /^https?:\/\//i.test(line)
                ? line
                : withPlaybackToken(
                    `/streams/${encodeURIComponent(video.id)}/${relDir}/${line.replace(/^\.\//, '')}`,
                    video.playback_token,
                  );
              return { url, rangeHeader };
            }
          }
        }
      }
    }

    const leaf = kind === 'init' ? 'init.mp4' : 'seg_00001.m4s';
    return {
      url: withPlaybackToken(
        `/streams/${encodeURIComponent(video.id)}/${relDir}/${leaf}`,
        video.playback_token,
      ),
      rangeHeader: 'bytes=0-511',
    };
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
    if (state.autoRefresh && !document.hidden) {
      state.pollTimer = setInterval(() => {
        if (!document.hidden) {
          pollSystemState(false);
        }
      }, 2000);
    }
  }

  function startServerLogsPolling() {
    if (state.serverLogsPollTimer) {
      clearInterval(state.serverLogsPollTimer);
      state.serverLogsPollTimer = null;
    }
    if (state.serverLogsAutoPoll && !document.hidden) {
      fetchServerLogs(false);
      state.serverLogsPollTimer = setInterval(() => {
        if (!document.hidden) {
          fetchServerLogs(false);
        }
      }, 2500);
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
    // Workspace navigation tabs
    dom.navTabWatch.addEventListener('click', () => switchTab('watch'));
    dom.navTabLibrary.addEventListener('click', () => switchTab('library'));
    dom.navTabLab.addEventListener('click', () => switchTab('lab'));
    dom.jumpToUploadBtn.addEventListener('click', () => switchTab('library'));
    dom.jumpToLabBtn.addEventListener('click', () => switchTab('lab'));

    // Header actions & collapsible settings drawer
    dom.toggleSettingsBtn.addEventListener('click', () => toggleSettingsDrawer());
    dom.toggleStatsBtn.addEventListener('click', () => toggleStatsOverlay());
    dom.closeStatsBtn.addEventListener('click', () => toggleStatsOverlay(false));
    dom.theaterModeBtn.addEventListener('click', () => toggleTheaterMode());

    dom.applyConfigBtn.addEventListener('click', () => {
      state.apiBase = normalizeBaseUrl(dom.apiBaseInput.value);
      dom.apiBaseInput.value = state.apiBase;
      state.playbackCookieVideos.clear();
      posterUrlCache.clear();
      const enteredToken = dom.authTokenInput.value.trim();
      if (enteredToken) {
        state.authToken = enteredToken;
        dom.authTokenInput.value = '';
        dom.authTokenInput.placeholder = 'Credential configured in memory';
      }
      storageAdminEndpointsExposed = true;
      state.authRequiredNotified = false;
      state.jwtWarningDismissedForToken = null;
      updateJwtExpiryIndicator();
      logEvent('info', `API Base set to ${state.apiBase}`, 'general');
      pollSystemState(true);
      if (state.serverLogsAutoPoll) {
        fetchServerLogs(false);
      }
      toggleSettingsDrawer(false);
    });

    if (dom.clearTokenBtn) {
      dom.clearTokenBtn.addEventListener('click', () => {
        state.authToken = '';
        state.authRequiredNotified = false;
        dom.authTokenInput.value = '';
        dom.authTokenInput.placeholder = 'sk_live_... or Bearer JWT';
        updateJwtExpiryIndicator();
        pollSystemState(true);
      });
    }

    if (dom.authBannerOpenBtn) {
      dom.authBannerOpenBtn.addEventListener('click', () => {
        toggleSettingsDrawer(true);
        if (dom.authTokenInput) {
          dom.authTokenInput.focus();
        }
      });
    }

    if (dom.jwtBannerRefreshBtn) {
      dom.jwtBannerRefreshBtn.addEventListener('click', () => {
        toggleSettingsDrawer(true);
        if (dom.authTokenInput) {
          dom.authTokenInput.focus();
          dom.authTokenInput.select();
        }
      });
    }

    if (dom.jwtBannerDismissBtn) {
      dom.jwtBannerDismissBtn.addEventListener('click', () => {
        state.jwtWarningDismissedForToken = state.authToken;
        if (dom.jwtExpiryBanner) dom.jwtExpiryBanner.classList.add('hidden');
      });
    }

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
      switchTab('watch');
      loadActiveStream();
    });
    dom.testInvalidProfilesBtn.addEventListener('click', async () => {
      if (!state.selectedVideo) return;
      dom.profilesCustomInput.value = '4k';
      state.activeProfilesFilter = '4k';
      state.protocol = 'hls';
      await probeEndpoint(
        withPlaybackToken(`${state.selectedVideo.hls_url}?profiles=4k`, state.selectedVideo.playback_token),
        { label: 'GET master.m3u8?profiles=4k' },
      );
      await loadActiveStream();
    });

    // Protocol & Range probe buttons
    dom.probeMasterBtn.addEventListener('click', () => {
      if (!state.selectedVideo) return;
      const q = dom.profilesCustomInput.value.trim();
      const rawPath = q
        ? `${state.selectedVideo.hls_url}?profiles=${encodeURIComponent(q)}`
        : state.selectedVideo.hls_url;
      probeEndpoint(
        withPlaybackToken(rawPath, state.selectedVideo.playback_token),
        { label: 'GET master.m3u8' },
      );
    });

    dom.probeMpdBtn.addEventListener('click', () => {
      if (!state.selectedVideo) return;
      const rawPath = state.selectedVideo.dash_url || `/streams/${state.selectedVideo.id}/manifest.mpd`;
      probeEndpoint(
        withPlaybackToken(rawPath, state.selectedVideo.playback_token),
        { label: 'GET manifest.mpd' },
      );
    });

    dom.probeInitBtn.addEventListener('click', async () => {
      const target = await resolveFirstSegmentTarget('init');
      if (target) {
        await probeEndpoint(target.url, {
          rangeHeader: target.rangeHeader,
          label: `Range init (${target.rangeHeader})`,
        });
      }
    });

    dom.probeSegBtn.addEventListener('click', async () => {
      const target = await resolveFirstSegmentTarget('seg');
      if (target) {
        await probeEndpoint(target.url, {
          rangeHeader: target.rangeHeader,
          label: `Range seg (${target.rangeHeader})`,
        });
      }
    });

    // Storyboard scrub timeline events
    if (dom.videoPlayer) {
      dom.videoPlayer.addEventListener('timeupdate', updateScrubBarProgress);
      dom.videoPlayer.addEventListener('loadedmetadata', updateScrubBarProgress);
      dom.videoPlayer.addEventListener('durationchange', updateScrubBarProgress);
      dom.videoPlayer.addEventListener('progress', updateScrubBarProgress);
    }

    if (dom.scrubTrack) {
      dom.scrubTrack.addEventListener('pointerdown', (e) => {
        if (e.button !== undefined && e.button !== 0) return;
        state.storyboard.dragging = true;
        if (typeof dom.scrubTrack.setPointerCapture === 'function') {
          try {
            dom.scrubTrack.setPointerCapture(e.pointerId);
          } catch {
            // Ignore pointer capture errors on synthetic events.
          }
        }
        handleScrubPointer(e.clientX, true);
      });
      dom.scrubTrack.addEventListener('pointermove', (e) => {
        handleScrubPointer(e.clientX, state.storyboard.dragging);
      });
      dom.scrubTrack.addEventListener('pointerup', (e) => {
        if (state.storyboard.dragging) {
          handleScrubPointer(e.clientX, true);
          state.storyboard.dragging = false;
        }
      });
      dom.scrubTrack.addEventListener('pointercancel', () => {
        state.storyboard.dragging = false;
        hideScrubTooltip();
      });
      dom.scrubTrack.addEventListener('mouseleave', () => {
        if (!state.storyboard.dragging) {
          hideScrubTooltip();
        }
      });
      dom.scrubTrack.addEventListener('keydown', (e) => {
        const duration = resolveStoryboardDuration();
        if (!dom.videoPlayer || duration <= 0) return;
        if (e.key === 'ArrowLeft') {
          e.preventDefault();
          dom.videoPlayer.currentTime = Math.max(0, (dom.videoPlayer.currentTime || 0) - 5);
          updateScrubBarProgress();
        } else if (e.key === 'ArrowRight') {
          e.preventDefault();
          dom.videoPlayer.currentTime = Math.min(duration, (dom.videoPlayer.currentTime || 0) + 5);
          updateScrubBarProgress();
        }
      });
    }

    // Storage catalog filter pills (Library & Watch queue)
    for (const container of [dom.libraryStorageFilters, dom.watchStorageFilters]) {
      if (container) {
        container.addEventListener('click', (e) => {
          const btn = e.target.closest('.filter-pill');
          if (btn && btn.dataset.storageFilter) {
            setStorageFilter(btn.dataset.storageFilter);
          }
        });
      }
    }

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

    document.addEventListener('visibilitychange', () => {
      if (document.hidden) {
        if (state.pollTimer) {
          clearInterval(state.pollTimer);
          state.pollTimer = null;
        }
        if (state.serverLogsPollTimer) {
          clearInterval(state.serverLogsPollTimer);
          state.serverLogsPollTimer = null;
        }
      } else {
        if (state.autoRefresh) {
          pollSystemState(false);
        }
        startAutoPolling();
        startServerLogsPolling();
      }
    });
  }

  function updateJwtExpiryIndicator() {
    const helper = window.StreamJwtSession;
    if (!helper || !dom.tokenExpiryPill || !dom.jwtExpiryBanner || !dom.jwtExpiryBannerText) {
      return;
    }
    const info = helper.evaluateTokenExpiry(state.authToken, Date.now(), 300);
    if (!info.isJwt || info.status === 'no_exp') {
      dom.tokenExpiryPill.classList.add('hidden');
      dom.jwtExpiryBanner.classList.add('hidden');
      dom.jwtExpiryBanner.classList.remove('expired');
      return;
    }

    const countdown = helper.formatCountdownSeconds(info.remainingSecs);
    dom.tokenExpiryPill.classList.remove('hidden');

    if (info.status === 'expired') {
      dom.tokenExpiryPill.className = 'status-pill status-err mono';
      dom.tokenExpiryPill.textContent = 'JWT Expired';
      dom.jwtExpiryBanner.classList.remove('hidden');
      dom.jwtExpiryBanner.classList.add('expired');
      dom.jwtExpiryBannerText.textContent =
        'Bearer JWT expired — API requests, uploads, and playback token calls may fail with 401 until you paste a refreshed token.';
      if (dom.jwtBannerDismissBtn) dom.jwtBannerDismissBtn.classList.add('hidden');
      if (dom.jwtBannerRefreshBtn) dom.jwtBannerRefreshBtn.textContent = 'Re-authenticate';
      return;
    }

    if (info.status === 'expiring_soon') {
      dom.tokenExpiryPill.className = 'status-pill status-warn mono';
      dom.tokenExpiryPill.textContent = `JWT: ${countdown}`;
      const dismissed = state.jwtWarningDismissedForToken === state.authToken;
      dom.jwtExpiryBanner.classList.toggle('hidden', dismissed);
      dom.jwtExpiryBanner.classList.remove('expired');
      dom.jwtExpiryBannerText.textContent = `Bearer JWT expires in ${countdown} — refresh your token before starting or continuing long uploads/playback.`;
      if (dom.jwtBannerDismissBtn) dom.jwtBannerDismissBtn.classList.remove('hidden');
      if (dom.jwtBannerRefreshBtn) dom.jwtBannerRefreshBtn.textContent = 'Update / Refresh Token';
      return;
    }

    dom.tokenExpiryPill.className = 'status-pill status-neutral mono';
    dom.tokenExpiryPill.textContent = `JWT: ${countdown}`;
    dom.jwtExpiryBanner.classList.add('hidden');
    dom.jwtExpiryBanner.classList.remove('expired');
  }

  async function init() {
    cacheDom();
    dom.apiBaseInput.value = state.apiBase;
    bindEvents();
    switchTab('watch');
    updateUploadButtons();
    updateJwtExpiryIndicator();
    renderDiagnosticsLogs();
    startAutoPolling();
    state.telemetryTimer = setInterval(updateTelemetry, 500);
    state.jwtCountdownTimer = setInterval(updateJwtExpiryIndicator, 1000);

    await pollSystemState(false);

    const videoId = new URLSearchParams(window.location.search).get('video');
    if (videoId && videoId.trim()) {
      await selectVideo(videoId.trim(), { updateHistory: false });
    } else if (Array.isArray(state.videos)) {
      const firstReady = state.videos.find((v) => v.status === 'ready');
      if (firstReady) {
        await selectVideo(firstReady.id, { updateHistory: false });
      }
    }
  }

  document.addEventListener('DOMContentLoaded', init);
})();
