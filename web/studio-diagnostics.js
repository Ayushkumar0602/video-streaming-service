/**
 * Stream Studio Diagnostics & Logging Helpers
 * Loaded via `<script defer>` before `web/app.js`.
 */
(function (root) {
  'use strict';

  function createStreamStudioDiagnostics(ctx) {
    const { state, dom } = ctx;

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
        .slice(0, ctx.MAX_LOG_ENTRIES);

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
    if (state.clientLogs.length > ctx.MAX_LOG_ENTRIES) {
      state.clientLogs.length = ctx.MAX_LOG_ENTRIES;
    }
    renderDiagnosticsLogs();
  }

  async function fetchServerLogs(manual = false) {
    if (!manual && document.hidden) return;
    try {
      const res = await ctx.apiFetch('/v1/diagnostics/logs?limit=100');
      if (!res.ok) {
        if (manual) {
          const msg = await ctx.safeReadErrorMessage(res);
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
      custom_stream_url: state.customStreamUrl ? ctx.redactTokenQuery(state.customStreamUrl) : null,
      protocol: state.protocol,
      abr_bandwidth_bps: ctx.getInitialBandwidthBps(),
      connection_hint: ctx.getConnectionHint(),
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


    return { categoryBadgeInfo, el, exportDiagnosticsJson, fetchServerLogs, formatBitrate, formatBytes, formatDuration, formatTimeLabel, logEvent, mapServerLogLevel, matchesLogFilter, renderDiagnosticsLogs, setConnectionPill, setLogFilter };
  }

  root.createStreamStudioDiagnostics = createStreamStudioDiagnostics;
})(typeof window !== 'undefined' ? window : globalThis);
