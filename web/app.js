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
    storageAdminEndpointsExposed: true,
    posterUrlCache: new Map(),
    lastWatchQueueSig: '',
    lastLibrarySig: '',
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

  const studioCtx = {
    state,
    dom,
    TUS_VERSION,
    MAX_LOG_ENTRIES,
  };
  const {
    el, formatBytes, formatDuration, formatBitrate, formatTimeLabel,
    renderDiagnosticsLogs, logEvent, fetchServerLogs, exportDiagnosticsJson,
    setConnectionPill, setLogFilter,
  } = window.createStreamStudioDiagnostics(studioCtx);
  const {
    normalizeStorageLocation, storageBadgeInfo, videoMatchesStorageFilter,
    setStorageFilter, renderStorageTargetDropdown, videosRenderSignature,
    pollSystemState, renderHealth, renderCounts, renderWatchQueue,
    renderVideoLibrary, syncSelectedVideoFromList, buildWatchUrl,
    copyWatchLink, openWatchTab, copyUrlToClipboard, deleteVideo,
    renderSelectedVideoDetails,
  } = window.createStreamStudioLibrary(studioCtx);
  const {
    formatScrubTime, clearStoryboard, loadStoryboardForVideo,
    resolveStoryboardDuration, updateScrubBarProgress, hideScrubTooltip,
    handleScrubPointer,
  } = window.createStreamStudioStoryboard(studioCtx);
  const {
    setSelectedFile, updateUploadProgress, updateTranscodeProgress,
    updateUploadButtons, probeTusOptions, startUpload, pauseUpload,
    resumeUpload, resetUploadTester, stopTranscodePolling,
    beginTranscodeTracking,
  } = window.createStreamStudioUpload(studioCtx);
  const { bindEvents } = window.createStreamStudioEvents(studioCtx);

  Object.assign(studioCtx, {
    el, formatBytes, formatDuration, formatBitrate, formatTimeLabel,
    renderDiagnosticsLogs, logEvent, fetchServerLogs, exportDiagnosticsJson,
    setConnectionPill, setLogFilter,
    normalizeStorageLocation, storageBadgeInfo, videoMatchesStorageFilter,
    setStorageFilter, renderStorageTargetDropdown, videosRenderSignature,
    pollSystemState, renderHealth, renderCounts, renderWatchQueue,
    renderVideoLibrary, syncSelectedVideoFromList, buildWatchUrl,
    copyWatchLink, openWatchTab, copyUrlToClipboard, deleteVideo,
    renderSelectedVideoDetails,
    formatScrubTime, clearStoryboard, loadStoryboardForVideo,
    resolveStoryboardDuration, updateScrubBarProgress, hideScrubTooltip,
    handleScrubPointer,
    setSelectedFile, updateUploadProgress, updateTranscodeProgress,
    updateUploadButtons, probeTusOptions, startUpload, pauseUpload,
    resumeUpload, resetUploadTester, stopTranscodePolling,
    beginTranscodeTracking,
    bindEvents,
    apiFetch, apiUrl, authHeaders, clearActivePlayer, getBufferedAheadSeconds,
    getConnectionHint, getInitialBandwidthBps, handleQualitySelectionChange,
    init, isApiOriginUrl, loadActiveStream, normalizeBaseUrl,
    playCustomStreamUrl, prefetchVideoManifest, probeEndpoint,
    redactTokenQuery, resolveFirstSegmentTarget, safeReadErrorMessage,
    sanitizeMediaCssUrl, selectVideo, stablePosterUrl, startAutoPolling,
    startServerLogsPolling, switchTab, toggleSettingsDrawer,
    toggleStatsOverlay, toggleTheaterMode, updateJwtExpiryIndicator,
    uploadViaSinglePut, withPlaybackToken,
  });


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
        state.posterUrlCache.delete(video.id);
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
    const cached = state.posterUrlCache.get(video.id);
    if (cached && cached.base === base && now - cached.cachedAt < 600_000) {
      return cached.signed;
    }
    const signed = withPlaybackToken(base, video.playback_token, video.id);
    state.posterUrlCache.set(video.id, { base, signed, cachedAt: now });
    return signed;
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
