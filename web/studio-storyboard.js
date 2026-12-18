/**
 * Stream Studio WebVTT Storyboard & Scrub Timeline
 * Loaded via `<script defer>` before `web/app.js`.
 */
(function (root) {
  'use strict';

  function createStreamStudioStoryboard(ctx) {
    const { state, dom } = ctx;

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
    const signedUrl = ctx.isApiOriginUrl(spriteUrl)
      ? ctx.withPlaybackToken(spriteUrl, playbackToken)
      : spriteUrl;
    if (!state.authToken || !ctx.isApiOriginUrl(signedUrl)) {
      return signedUrl;
    }
    try {
      const res = await fetch(signedUrl, {
        headers: ctx.authHeaders(),
        credentials: ctx.isApiOriginUrl(signedUrl) ? 'include' : 'same-origin',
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

    const vttUrl = ctx.withPlaybackToken(ctx.apiUrl(rawVttPath), video.playback_token, video.id);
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
      const fetchOpts = ctx.isApiOriginUrl(vttUrl)
        ? { headers: ctx.authHeaders(), credentials: 'include' }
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
      const bufEnd = current + ctx.getBufferedAheadSeconds(dom.videoPlayer);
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
      const safeBgUrl = ctx.sanitizeMediaCssUrl(state.storyboard.spriteUrl || cue.spriteUrl);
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


    return { clearStoryboard, findStoryboardCueAt, formatScrubTime, handleScrubPointer, hideScrubTooltip, loadStoryboardForVideo, parseStoryboardVtt, parseVttTimestamp, resolveSpriteBackgroundUrl, resolveStoryboardDuration, updateScrubBarProgress };
  }

  root.createStreamStudioStoryboard = createStreamStudioStoryboard;
})(typeof window !== 'undefined' ? window : globalThis);
