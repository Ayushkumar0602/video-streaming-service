/**
 * Stream Studio Library, Queue & Health Polling Views
 * Loaded via `<script defer>` before `web/app.js`.
 */
(function (root) {
  'use strict';

  function createStreamStudioLibrary(ctx) {
    const { state, dom } = ctx;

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
        ctx.apiFetch('/healthz'),
        ctx.apiFetch('/v1/videos?limit=50&offset=0'),
        state.storageAdminEndpointsExposed
          ? ctx.apiFetch('/v1/storage/profiles').catch(() => null)
          : Promise.resolve(null),
        state.storageAdminEndpointsExposed
          ? ctx.apiFetch('/v1/storage/status').catch(() => null)
          : Promise.resolve(null),
      ]);
      if (
        profilesRes && (profilesRes.status === 401 || profilesRes.status === 403 || profilesRes.status === 404)
      ) {
        state.storageAdminEndpointsExposed = false;
      }
      if (
        statusRes && (statusRes.status === 401 || statusRes.status === 403 || statusRes.status === 404)
      ) {
        state.storageAdminEndpointsExposed = false;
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
        ctx.setConnectionPill('ready', `Connected (${health.mode || 'protected'})`);
      } else if (videosRes.status === 401) {
        renderStorageTargetDropdown(health, state.storageProfiles, state.storageStatus, state.videos || []);
        ctx.setConnectionPill('warn', 'Auth Required');
        if (dom.studioAuthBanner) dom.studioAuthBanner.classList.remove('hidden');
        if (!state.authRequiredNotified || manual) {
          state.authRequiredNotified = true;
          ctx.logEvent('warn', 'GET /v1/videos -> 401 Unauthorized (enter API Key / Bearer JWT in Settings)', 'network');
          if (manual) ctx.toggleSettingsDrawer(true);
        }
      } else {
        renderStorageTargetDropdown(health, state.storageProfiles, state.storageStatus, state.videos || []);
        const errText = await ctx.safeReadErrorMessage(videosRes);
        ctx.setConnectionPill('warn', `HTTP ${videosRes.status}`);
        ctx.logEvent('warn', `GET /v1/videos -> ${videosRes.status}: ${errText}`, 'network');
      }

      if (dom.healthUpdatedAt) {
        dom.healthUpdatedAt.textContent = `Last poll: ${new Date().toLocaleTimeString('en-GB', { hour12: false })}`;
      }
      if (manual && videosRes.ok) {
        ctx.logEvent('ok', `Refreshed /healthz & /v1/videos (${state.videos.length} videos)`, 'network');
      }
    } catch (err) {
      ctx.setConnectionPill('failed', 'Disconnected');
      ctx.logEvent('err', `Poll failed: ${err.message}`, 'error');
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
        ctx.el('span', 'badge badge-info', 'worker: disabled (api mode)'),
      );
    } else if (health.encoder === undefined && health.ffmpeg_available === undefined) {
      dom.healthEncoder.textContent = 'protected';
      dom.healthConcurrency.textContent = 'protected';
      dom.healthTools.replaceChildren(
        ctx.el('span', 'badge badge-neutral', 'hardened healthz'),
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
      ...profiles.map((p) => ctx.el('span', 'badge badge-info', p)),
    );
  }

  function makeToolBadge(name, available) {
    return ctx.el(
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
    if (sig === state.lastWatchQueueSig) return;
    state.lastWatchQueueSig = sig;
    if (videos.length === 0) {
      dom.watchQueueList.replaceChildren(
        ctx.el('p', 'empty-state', 'No videos yet. Upload one in Library & Upload.'),
      );
      return;
    }
    if (filtered.length === 0) {
      const activeLabel = storageBadgeInfo(state.storageFilter).label;
      dom.watchQueueList.replaceChildren(
        ctx.el('p', 'empty-state', `No videos stored on ${activeLabel} yet.`),
      );
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const video of filtered) {
      const isSelected = state.selectedVideo && state.selectedVideo.id === video.id;
      const item = ctx.el('article', `queue-item${isSelected ? ' selected' : ''}`);
      item.addEventListener('mouseenter', () => ctx.prefetchVideoManifest(video));
      item.addEventListener('click', () => ctx.selectVideo(video.id));

      const thumb = ctx.el('div', 'queue-thumb');
      if (video.poster_url && video.status === 'ready') {
        const img = document.createElement('img');
        img.src = ctx.stablePosterUrl(video);
        img.alt = 'Poster';
        img.loading = 'lazy';
        img.addEventListener('error', () => {
          state.posterUrlCache.delete(video.id);
          thumb.replaceChildren(ctx.el('span', null, 'READY'));
        });
        thumb.appendChild(img);
      } else {
        thumb.appendChild(ctx.el('span', null, video.status.toUpperCase()));
      }

      const meta = ctx.el('div', 'queue-meta');
      const displayName = video.title || video.original_filename || video.id;
      meta.appendChild(ctx.el('div', 'queue-title', displayName));

      const sub = ctx.el('div', 'queue-sub');
      const statusText = video.status === 'processing'
        ? (video.stage_detail ? `${video.progress_pct}% ${video.stage_detail}` : `${video.status} ${video.progress_pct}%`)
        : video.status;
      sub.appendChild(ctx.el('span', `status-pill status-${video.status}`, statusText));
      const stBadge = storageBadgeInfo(video.storage_location);
      sub.appendChild(ctx.el('span', `storage-badge ${stBadge.className}`, stBadge.shortLabel));
      sub.appendChild(ctx.el('span', null, ctx.formatDuration(video.duration_secs)));
      if (video.source_width && video.source_height) {
        sub.appendChild(ctx.el('span', null, `${video.source_height}p`));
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
    if (sig === state.lastLibrarySig) return;
    state.lastLibrarySig = sig;
    if (videos.length === 0) {
      dom.videoLibraryList.replaceChildren(
        ctx.el('p', 'empty-state', 'No videos yet. Drop a file in the Uploader to begin.'),
      );
      return;
    }
    if (filtered.length === 0) {
      const activeLabel = storageBadgeInfo(state.storageFilter).label;
      dom.videoLibraryList.replaceChildren(
        ctx.el('p', 'empty-state', `No videos cataloged under ${activeLabel}.`),
      );
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const video of filtered) {
      const isSelected = state.selectedVideo && state.selectedVideo.id === video.id;
      const card = ctx.el('article', `video-card${isSelected ? ' selected' : ''}`);
      card.addEventListener('mouseenter', () => ctx.prefetchVideoManifest(video));

      const posterBox = ctx.el('div', 'poster-box');
      if (video.poster_url && video.status === 'ready') {
        const img = document.createElement('img');
        img.src = ctx.stablePosterUrl(video);
        img.alt = 'Video poster';
        img.loading = 'lazy';
        img.addEventListener('error', () => {
          state.posterUrlCache.delete(video.id);
          posterBox.replaceChildren(ctx.el('span', null, 'NO POSTER'));
        });
        posterBox.appendChild(img);
      } else {
        posterBox.appendChild(ctx.el('span', null, video.status.toUpperCase()));
      }

      const info = ctx.el('div', 'video-info');
      const titleRow = ctx.el('div', 'video-title-row');
      const displayName = video.title || video.original_filename || video.id;
      titleRow.appendChild(ctx.el('span', 'video-title', displayName));

      const stBadge = storageBadgeInfo(video.storage_location);
      titleRow.appendChild(ctx.el('span', `storage-badge ${stBadge.className}`, stBadge.label));

      const statusText = video.status === 'processing'
        ? (video.stage_detail ? `${video.progress_pct}% · ${video.stage_detail}` : `${video.status} ${video.progress_pct}%`)
        : video.status;
      titleRow.appendChild(ctx.el('span', `status-pill status-${video.status}`, statusText));
      info.appendChild(titleRow);

      const metaLine = ctx.el('div', 'video-meta-line');
      const resLabel = video.source_width && video.source_height
        ? `${video.source_width}x${video.source_height}`
        : '—';
      metaLine.appendChild(ctx.el('span', null, `ID: ${video.id.slice(0, 13)}…`));
      metaLine.appendChild(ctx.el('span', null, `Storage: ${stBadge.label}`));
      metaLine.appendChild(ctx.el('span', null, `Dur: ${ctx.formatDuration(video.duration_secs)}`));
      metaLine.appendChild(ctx.el('span', null, `Res: ${resLabel}`));
      metaLine.appendChild(ctx.el('span', null, video.has_dash ? 'HLS + DASH' : 'HLS only'));
      info.appendChild(metaLine);

      if (video.error_message) {
        info.appendChild(ctx.el('div', 'video-error', `Error: ${video.error_message}`));
      }

      const actions = ctx.el('div', 'btn-row');
      const inspectBtn = ctx.el(
        'button',
        'btn btn-primary btn-sm',
        video.status === 'ready' ? 'Watch Now' : 'Inspect',
      );
      inspectBtn.type = 'button';
      inspectBtn.addEventListener('click', () => {
        ctx.switchTab('watch');
        ctx.selectVideo(video.id);
      });
      actions.appendChild(inspectBtn);

      const copyWatchBtn = ctx.el('button', 'btn btn-secondary btn-sm', 'Copy Watch Link');
      copyWatchBtn.type = 'button';
      copyWatchBtn.addEventListener('click', () => copyWatchLink(video));
      actions.appendChild(copyWatchBtn);

      const copyHlsBtn = ctx.el('button', 'btn btn-ghost btn-sm', 'Copy HLS URL');
      copyHlsBtn.type = 'button';
      copyHlsBtn.addEventListener('click', () => copyUrlToClipboard(video.hls_url, 'HLS URL'));
      actions.appendChild(copyHlsBtn);

      if (video.has_dash && video.dash_url) {
        const copyDashBtn = ctx.el('button', 'btn btn-ghost btn-sm', 'Copy DASH');
        copyDashBtn.type = 'button';
        copyDashBtn.addEventListener('click', () => copyUrlToClipboard(video.dash_url, 'DASH URL'));
        actions.appendChild(copyDashBtn);
      }

      const deleteBtn = ctx.el('button', 'btn btn-danger btn-sm', 'Delete');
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
      ctx.selectVideo(match.id);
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
      ctx.logEvent('ok', `Copied Watch Link: ${ctx.redactTokenQuery(watchUrl)}`, 'general');
    } catch {
      ctx.logEvent('info', `Watch Link: ${ctx.redactTokenQuery(watchUrl)}`, 'general');
    }
  }

  function openWatchTab(videoId) {
    const target = `/?video=${encodeURIComponent(videoId)}`;
    window.open(target, '_blank', 'noopener');
  }

  async function copyUrlToClipboard(relOrAbs, label) {
    const full = ctx.apiUrl(relOrAbs);
    try {
      await navigator.clipboard.writeText(full);
      ctx.logEvent('ok', `Copied ${label}: ${ctx.redactTokenQuery(full)}`, 'general');
    } catch {
      ctx.logEvent('info', `${label}: ${ctx.redactTokenQuery(full)}`, 'general');
    }
  }

  async function deleteVideo(videoId) {
    try {
      const res = await ctx.apiFetch(`/v1/videos/${encodeURIComponent(videoId)}`, {
        method: 'DELETE',
      });
      if (res.status === 204 || res.ok) {
        ctx.logEvent('ok', `DELETE /v1/videos/${videoId} -> ${res.status}`, 'network');
        if (state.selectedVideo && state.selectedVideo.id === videoId) {
          ctx.clearActivePlayer();
        }
        await pollSystemState(false);
      } else {
        const msg = await ctx.safeReadErrorMessage(res);
        ctx.logEvent('err', `DELETE /v1/videos/${videoId} -> ${res.status}: ${msg}`, 'error');
      }
    } catch (err) {
      ctx.logEvent('err', `Delete failed: ${err.message}`, 'error');
    }
  }


  function renderSelectedVideoDetails(video) {
    const title = video.title || video.original_filename || video.id;
    if (dom.activeVideoTitle) {
      dom.activeVideoTitle.textContent = title;
    }
    const stBadge = storageBadgeInfo(video.storage_location);
    dom.activeVideoSummary.textContent = `${video.id} · storage=${stBadge.label} · status=${video.status} · ${video.source_width || '?'}x${video.source_height || '?'} · ${ctx.formatDuration(video.duration_secs)}`;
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
      ...renditions.map((r) => ctx.el(
        'span',
        'badge badge-info',
        `${r.profile_name}: ${r.width}x${r.height} @ ${r.bitrate_kbps} kbps (${r.codec})`,
      )),
    );

    const profileNames = renditions.length > 0
      ? renditions.map((r) => r.profile_name)
      : (state.health?.profiles || []);

    const checkboxes = profileNames.map((name) => {
      const wrap = ctx.el('label', 'toggle-pill');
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
      wrap.appendChild(ctx.el('span', null, name));
      return wrap;
    });
    dom.profileCheckboxes.replaceChildren(...checkboxes);
  }



    return { buildWatchUrl, copyUrlToClipboard, copyWatchLink, deleteVideo, makeToolBadge, normalizeStorageLocation, openWatchTab, pollSystemState, renderCounts, renderHealth, renderSelectedVideoDetails, renderStorageTargetDropdown, renderVideoLibrary, renderWatchQueue, setStorageFilter, storageBadgeInfo, syncSelectedVideoFromList, videoMatchesStorageFilter, videosRenderSignature };
  }

  root.createStreamStudioLibrary = createStreamStudioLibrary;
})(typeof window !== 'undefined' ? window : globalThis);
