/**
 * Stream Studio Latency-Aware ABR Engine ("YouTube-style" dual-EWMA + buffer hysteresis)
 *
 * Solves two root causes of low-quality lock-in even on fast connections:
 *   1. Excludes HTTP 307 redirect, DNS, TLS, and server TTFB (`loading.start -> loading.first`)
 *      so proxy/redirect RTT does not masquerade as slow network bandwidth.
 *   2. Excludes tiny init/audio/control chunks (< minPayloadSampleBytes, default 64 KiB)
 *      whose handshake latency would otherwise produce artificially tiny bps samples.
 */
(function (root) {
  'use strict';

  const STORAGE_KEY = 'stream_abr_last_bps_v1';
  const STORAGE_MAX_AGE_MS = 15 * 60 * 1000;

  function loadPersistedBps(storage, nowMs) {
    if (!storage || typeof storage.getItem !== 'function') return null;
    try {
      const raw = storage.getItem(STORAGE_KEY);
      if (!raw) return null;
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed.bps !== 'number' || !Number.isFinite(parsed.bps)) return null;
      if (typeof parsed.ts === 'number' && nowMs - parsed.ts > STORAGE_MAX_AGE_MS) return null;
      if (parsed.bps <= 0) return null;
      return parsed.bps;
    } catch {
      return null;
    }
  }

  function savePersistedBps(storage, bps, nowMs) {
    if (!storage || typeof storage.setItem !== 'function') return;
    if (!Number.isFinite(bps) || bps <= 0) return;
    try {
      storage.setItem(STORAGE_KEY, JSON.stringify({ bps: Math.round(bps), ts: nowMs }));
    } catch {
      // Ignore quota / privacy mode failures.
    }
  }

  class YouTubeAbrEstimator {
    constructor(options = {}) {
      const nowFn = typeof options.now === 'function' ? options.now : () => Date.now();
      this.now = nowFn;
      this.storage = options.storage || null;

      const defaultBps = Number(options.defaultBandwidthBps || options.default_bandwidth_bps || 5_000_000);
      const persisted = loadPersistedBps(this.storage, this.now());
      this.defaultBandwidthBps = persisted || defaultBps;

      this.minPayloadSampleBytes = Number(
        options.minPayloadSampleBytes || options.min_payload_sample_bytes || 65_536
      );
      this.fastHalfLifeSecs = Number(options.fastHalfLifeSecs || 2.0);
      this.slowHalfLifeSecs = Number(options.slowHalfLifeSecs || 6.0);
      this.minBufferSecs = Number(options.minBufferSecs || options.min_buffer_secs || 4);
      this.maxBufferSecs = Number(options.maxBufferSecs || options.max_buffer_secs || 20);
      this.upgradeHysteresis = Number(options.upgradeHysteresis || 1.12);

      this.fastEwma = this.defaultBandwidthBps;
      this.slowEwma = this.defaultBandwidthBps;
      this.sampleCount = 0;
      this.recoveryStreak = 0;
    }

    /**
     * Extracts pure wire payload transfer duration (ms), excluding redirect / DNS / TLS / TTFB.
     */
    computePureTransferMs({ url, loadingStartMs, loadingFirstMs, loadingEndMs, performanceApi }) {
      if (url && performanceApi && typeof performanceApi.getEntriesByName === 'function') {
        try {
          const entries = performanceApi.getEntriesByName(url);
          if (entries && entries.length > 0) {
            const last = entries[entries.length - 1];
            if (
              last &&
              typeof last.responseStart === 'number' &&
              typeof last.responseEnd === 'number' &&
              last.responseEnd > last.responseStart &&
              (last.transferSize === undefined || last.transferSize > 0)
            ) {
              return Math.max(1, last.responseEnd - last.responseStart);
            }
          }
        } catch {
          // Fall back to loader stats below.
        }
      }

      const end = Number(loadingEndMs || 0);
      const start = Number(loadingStartMs || 0);
      const first = Number(loadingFirstMs || 0);
      const baseline = first >= start && first <= end ? first : start;
      return Math.max(1, end - baseline);
    }

    /**
     * Records one fragment download sample. Tiny control/init chunks (< minPayloadSampleBytes)
     * are ignored so handshake jitter never depresses bandwidth estimates.
     */
    recordSample(sample) {
      const bytes = Number(sample?.bytes || 0);
      if (!Number.isFinite(bytes) || bytes < this.minPayloadSampleBytes) {
        return {
          ignored: true,
          bps: this.getEstimate(),
          transferMs: null,
        };
      }

      const transferMs = this.computePureTransferMs(sample);
      const sampleBps = (bytes * 8 * 1000) / transferMs;
      const clampedBps = Math.max(50_000, Math.min(500_000_000, sampleBps));

      // Weight decays cleanly with actual segment download duration (at least 0.25s floor).
      const dtSecs = Math.max(0.25, transferMs / 1000);
      const decayFast = Math.exp((-Math.LN2 * dtSecs) / this.fastHalfLifeSecs);
      const decaySlow = Math.exp((-Math.LN2 * dtSecs) / this.slowHalfLifeSecs);

      if (this.sampleCount === 0) {
        this.fastEwma = clampedBps;
        this.slowEwma = clampedBps;
      } else {
        this.fastEwma = decayFast * this.fastEwma + (1 - decayFast) * clampedBps;
        this.slowEwma = decaySlow * this.slowEwma + (1 - decaySlow) * clampedBps;
      }
      this.sampleCount += 1;

      if (this.fastEwma > this.slowEwma * 1.15) {
        this.recoveryStreak += 1;
      } else {
        this.recoveryStreak = 0;
      }

      const estimate = this.getEstimate();
      savePersistedBps(this.storage, estimate, this.now());
      return {
        ignored: false,
        bps: estimate,
        sampleBps: clampedBps,
        transferMs,
      };
    }

    getEstimate() {
      if (this.recoveryStreak >= 2) {
        return this.fastEwma;
      }
      return Math.min(this.fastEwma, this.slowEwma);
    }

    /**
     * Selects optimal level index using buffer-aware safety factor + upward hysteresis.
     */
    selectLevel(levels, currentLevelIndex = 0, bufferSecs = 10) {
      if (!Array.isArray(levels) || levels.length === 0) return -1;

      const estimate = this.getEstimate();
      let safety = 0.85;
      if (bufferSecs <= this.minBufferSecs) {
        safety = 0.72;
      } else if (bufferSecs >= this.maxBufferSecs) {
        safety = 0.94;
      } else {
        const span = Math.max(1, this.maxBufferSecs - this.minBufferSecs);
        const ratio = (bufferSecs - this.minBufferSecs) / span;
        safety = 0.80 + ratio * 0.14;
      }

      const effectiveBps = estimate * safety;
      let chosen = 0;
      for (let i = 0; i < levels.length; i += 1) {
        const bitrate = Number(levels[i]?.bitrate || 0);
        const threshold = i > currentLevelIndex ? bitrate * this.upgradeHysteresis : bitrate;
        if (effectiveBps >= threshold) {
          chosen = i;
        }
      }
      return chosen;
    }
  }

  /**
   * Builds a custom hls.js Fragment Loader class that strips redirect/TTFB overhead from
   * `stats.loading` timing so `hls.js` perceives true network payload speed.
   */
  function createLatencyAwareLoaderClass(BaseLoader, estimator, performanceApi) {
    return class LatencyAwareAbrLoader extends BaseLoader {
      load(context, config, callbacks) {
        const wrappedCallbacks = {
          ...callbacks,
          onSuccess: (response, stats, ctx, networkDetails) => {
            try {
              const bytes = Number(
                stats?.loaded || response?.data?.byteLength || response?.data?.length || 0
              );
              const res = estimator.recordSample({
                url: ctx?.url || context?.url,
                bytes,
                loadingStartMs: stats?.loading?.start,
                loadingFirstMs: stats?.loading?.first,
                loadingEndMs: stats?.loading?.end,
                performanceApi,
              });

              if (stats && stats.loading) {
                if (res.ignored && bytes > 0 && estimator.getEstimate() > 0) {
                  // Synthesize loading timings matching estimator so tiny init/audio chunks
                  // never pull down hls.js internal AbrController bandwidth.
                  const synthMs = Math.max(1, (bytes * 8 * 1000) / estimator.getEstimate());
                  stats.loading.start = stats.loading.end - synthMs;
                  stats.loading.first = stats.loading.start + 0.5;
                } else if (!res.ignored && typeof res.transferMs === 'number') {
                  stats.loading.start = stats.loading.end - res.transferMs;
                  stats.loading.first = stats.loading.start + 0.5;
                }
              }
            } catch {
              // Never break media playback on telemetry math.
            }
            if (callbacks && typeof callbacks.onSuccess === 'function') {
              callbacks.onSuccess(response, stats, ctx, networkDetails);
            }
          },
        };
        return super.load(context, config, wrappedCallbacks);
      }
    };
  }

  /**
   * Produces a tuned Hls.js config backed by `LatencyAwareAbrLoader` and `YouTubeAbrEstimator`.
   */
  function createAbrHlsConfig(policy = {}, HlsLib, storage, performanceApi) {
    const estimator = new YouTubeAbrEstimator({
      ...policy,
      storage: storage || (typeof window !== 'undefined' ? window.sessionStorage : null),
    });
    const perf = performanceApi || (typeof performance !== 'undefined' ? performance : null);

    const cfg = {
      enableWorker: true,
      lowLatencyMode: false,
      startLevel: -1,
      abrEwmaDefaultEstimate: estimator.getEstimate(),
      abrBandWidthFactor: 0.90,
      abrBandWidthUpFactor: 0.85,
      abrEwmaFastVoD: 2.0,
      abrEwmaSlowVoD: 6.0,
      maxBufferLength: Number(policy.max_buffer_secs || 30),
      maxMaxBufferLength: Math.max(30, Number(policy.max_buffer_secs || 30) * 2),
      backBufferLength: 30,
      _abrEstimator: estimator,
    };

    if (HlsLib && HlsLib.DefaultConfig && HlsLib.DefaultConfig.loader) {
      cfg.fLoader = createLatencyAwareLoaderClass(HlsLib.DefaultConfig.loader, estimator, perf);
    }
    return cfg;
  }

  const exported = {
    YouTubeAbrEstimator,
    createLatencyAwareLoaderClass,
    createAbrHlsConfig,
  };

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = exported;
  } else {
    root.StreamAbrEngine = exported;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
