/**
 * Stream Studio DOM Event Bindings
 * Loaded via `<script defer>` before `web/app.js`.
 */
(function (root) {
  'use strict';

  function createStreamStudioEvents(ctx) {
    const { state, dom } = ctx;

  function bindEvents() {
    // Workspace navigation tabs
    dom.navTabWatch.addEventListener('click', () => ctx.switchTab('watch'));
    dom.navTabLibrary.addEventListener('click', () => ctx.switchTab('library'));
    dom.navTabLab.addEventListener('click', () => ctx.switchTab('lab'));
    dom.jumpToUploadBtn.addEventListener('click', () => ctx.switchTab('library'));
    dom.jumpToLabBtn.addEventListener('click', () => ctx.switchTab('lab'));

    // Header actions & collapsible settings drawer
    dom.toggleSettingsBtn.addEventListener('click', () => ctx.toggleSettingsDrawer());
    dom.toggleStatsBtn.addEventListener('click', () => ctx.toggleStatsOverlay());
    dom.closeStatsBtn.addEventListener('click', () => ctx.toggleStatsOverlay(false));
    dom.theaterModeBtn.addEventListener('click', () => ctx.toggleTheaterMode());

    dom.applyConfigBtn.addEventListener('click', () => {
      state.apiBase = ctx.normalizeBaseUrl(dom.apiBaseInput.value);
      dom.apiBaseInput.value = state.apiBase;
      state.playbackCookieVideos.clear();
      state.posterUrlCache.clear();
      const enteredToken = dom.authTokenInput.value.trim();
      if (enteredToken) {
        state.authToken = enteredToken;
        dom.authTokenInput.value = '';
        dom.authTokenInput.placeholder = 'Credential configured in memory';
      }
      state.storageAdminEndpointsExposed = true;
      state.authRequiredNotified = false;
      state.jwtWarningDismissedForToken = null;
      ctx.updateJwtExpiryIndicator();
      ctx.logEvent('info', `API Base set to ${state.apiBase}`, 'general');
      ctx.pollSystemState(true);
      if (state.serverLogsAutoPoll) {
        ctx.fetchServerLogs(false);
      }
      ctx.toggleSettingsDrawer(false);
    });

    if (dom.clearTokenBtn) {
      dom.clearTokenBtn.addEventListener('click', () => {
        state.authToken = '';
        state.authRequiredNotified = false;
        dom.authTokenInput.value = '';
        dom.authTokenInput.placeholder = 'sk_live_... or Bearer JWT';
        ctx.updateJwtExpiryIndicator();
        ctx.pollSystemState(true);
      });
    }

    if (dom.authBannerOpenBtn) {
      dom.authBannerOpenBtn.addEventListener('click', () => {
        ctx.toggleSettingsDrawer(true);
        if (dom.authTokenInput) {
          dom.authTokenInput.focus();
        }
      });
    }

    if (dom.jwtBannerRefreshBtn) {
      dom.jwtBannerRefreshBtn.addEventListener('click', () => {
        ctx.toggleSettingsDrawer(true);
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
      ctx.startAutoPolling();
    });

    dom.refreshNowBtn.addEventListener('click', () => ctx.pollSystemState(true));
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
        ctx.setSelectedFile(e.dataTransfer.files[0]);
      }
    });
    dom.fileInput.addEventListener('change', () => {
      if (dom.fileInput.files?.length) {
        ctx.setSelectedFile(dom.fileInput.files[0]);
      }
    });

    dom.uploadModeSelect.addEventListener('change', () => {
      dom.chunkSizeField.style.display = dom.uploadModeSelect.value === 'tus' ? '' : 'none';
      ctx.updateUploadButtons();
    });

    dom.startUploadBtn.addEventListener('click', startUpload);
    dom.pauseUploadBtn.addEventListener('click', pauseUpload);
    dom.resumeUploadBtn.addEventListener('click', resumeUpload);
    dom.resetUploadBtn.addEventListener('click', resetUploadTester);

    // Selected video quick links
    dom.selectedCopyWatchBtn.addEventListener('click', () => {
      if (state.selectedVideo) ctx.copyWatchLink(state.selectedVideo);
    });
    dom.selectedOpenWatchBtn.addEventListener('click', () => {
      if (state.selectedVideo) ctx.openWatchTab(state.selectedVideo.id);
    });
    dom.selectedCopyHlsBtn.addEventListener('click', () => {
      if (state.selectedVideo) ctx.copyUrlToClipboard(state.selectedVideo.hls_url, 'HLS URL');
    });
    dom.selectedCopyDashBtn.addEventListener('click', () => {
      if (state.selectedVideo?.dash_url) ctx.copyUrlToClipboard(state.selectedVideo.dash_url, 'DASH URL');
    });

    // Custom stream URL player
    dom.playCustomUrlBtn.addEventListener('click', () => {
      ctx.playCustomStreamUrl(dom.customStreamUrl.value);
    });
    dom.customStreamUrl.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        e.preventDefault();
        ctx.playCustomStreamUrl(dom.customStreamUrl.value);
      }
    });

    // Player & profile filters
    dom.protoHlsBtn.addEventListener('click', () => {
      state.protocol = 'hls';
      ctx.loadActiveStream();
    });
    dom.protoDashBtn.addEventListener('click', () => {
      if (state.customStreamUrl || state.selectedVideo?.has_dash) {
        state.protocol = 'dash';
        ctx.loadActiveStream();
      }
    });
    dom.reloadPlayerBtn.addEventListener('click', loadActiveStream);
    dom.qualitySelect.addEventListener('change', handleQualitySelectionChange);

    dom.applyProfilesBtn.addEventListener('click', () => {
      state.activeProfilesFilter = dom.profilesCustomInput.value.trim();
      state.protocol = 'hls';
      ctx.switchTab('watch');
      ctx.loadActiveStream();
    });
    dom.testInvalidProfilesBtn.addEventListener('click', async () => {
      if (!state.selectedVideo) return;
      dom.profilesCustomInput.value = '4k';
      state.activeProfilesFilter = '4k';
      state.protocol = 'hls';
      await ctx.probeEndpoint(
        ctx.withPlaybackToken(`${state.selectedVideo.hls_url}?profiles=4k`, state.selectedVideo.playback_token),
        { label: 'GET master.m3u8?profiles=4k' },
      );
      await ctx.loadActiveStream();
    });

    // Protocol & Range probe buttons
    dom.probeMasterBtn.addEventListener('click', () => {
      if (!state.selectedVideo) return;
      const q = dom.profilesCustomInput.value.trim();
      const rawPath = q
        ? `${state.selectedVideo.hls_url}?profiles=${encodeURIComponent(q)}`
        : state.selectedVideo.hls_url;
      ctx.probeEndpoint(
        ctx.withPlaybackToken(rawPath, state.selectedVideo.playback_token),
        { label: 'GET master.m3u8' },
      );
    });

    dom.probeMpdBtn.addEventListener('click', () => {
      if (!state.selectedVideo) return;
      const rawPath = state.selectedVideo.dash_url || `/streams/${state.selectedVideo.id}/manifest.mpd`;
      ctx.probeEndpoint(
        ctx.withPlaybackToken(rawPath, state.selectedVideo.playback_token),
        { label: 'GET manifest.mpd' },
      );
    });

    dom.probeInitBtn.addEventListener('click', async () => {
      const target = await ctx.resolveFirstSegmentTarget('init');
      if (target) {
        await ctx.probeEndpoint(target.url, {
          rangeHeader: target.rangeHeader,
          label: `Range init (${target.rangeHeader})`,
        });
      }
    });

    dom.probeSegBtn.addEventListener('click', async () => {
      const target = await ctx.resolveFirstSegmentTarget('seg');
      if (target) {
        await ctx.probeEndpoint(target.url, {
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
        ctx.handleScrubPointer(e.clientX, true);
      });
      dom.scrubTrack.addEventListener('pointermove', (e) => {
        ctx.handleScrubPointer(e.clientX, state.storyboard.dragging);
      });
      dom.scrubTrack.addEventListener('pointerup', (e) => {
        if (state.storyboard.dragging) {
          ctx.handleScrubPointer(e.clientX, true);
          state.storyboard.dragging = false;
        }
      });
      dom.scrubTrack.addEventListener('pointercancel', () => {
        state.storyboard.dragging = false;
        ctx.hideScrubTooltip();
      });
      dom.scrubTrack.addEventListener('mouseleave', () => {
        if (!state.storyboard.dragging) {
          ctx.hideScrubTooltip();
        }
      });
      dom.scrubTrack.addEventListener('keydown', (e) => {
        const duration = ctx.resolveStoryboardDuration();
        if (!dom.videoPlayer || duration <= 0) return;
        if (e.key === 'ArrowLeft') {
          e.preventDefault();
          dom.videoPlayer.currentTime = Math.max(0, (dom.videoPlayer.currentTime || 0) - 5);
          ctx.updateScrubBarProgress();
        } else if (e.key === 'ArrowRight') {
          e.preventDefault();
          dom.videoPlayer.currentTime = Math.min(duration, (dom.videoPlayer.currentTime || 0) + 5);
          ctx.updateScrubBarProgress();
        }
      });
    }

    // Storage catalog filter pills (Library & Watch queue)
    for (const container of [dom.libraryStorageFilters, dom.watchStorageFilters]) {
      if (container) {
        container.addEventListener('click', (e) => {
          const btn = e.target.closest('.filter-pill');
          if (btn && btn.dataset.storageFilter) {
            ctx.setStorageFilter(btn.dataset.storageFilter);
          }
        });
      }
    }

    // Diagnostics log controls
    dom.logFilterPills.addEventListener('click', (e) => {
      const btn = e.target.closest('.filter-pill');
      if (btn && btn.dataset.logFilter) {
        ctx.setLogFilter(btn.dataset.logFilter);
      }
    });
    dom.serverLogsAutoToggle.addEventListener('change', () => {
      state.serverLogsAutoPoll = dom.serverLogsAutoToggle.checked;
      ctx.startServerLogsPolling();
    });
    dom.refreshServerLogsBtn.addEventListener('click', () => ctx.fetchServerLogs(true));
    dom.exportLogsBtn.addEventListener('click', exportDiagnosticsJson);
    dom.clearLogBtn.addEventListener('click', () => {
      state.clientLogs = [];
      state.serverLogs = [];
      ctx.renderDiagnosticsLogs();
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
          ctx.pollSystemState(false);
        }
        ctx.startAutoPolling();
        ctx.startServerLogsPolling();
      }
    });
  }


    return { bindEvents };
  }

  root.createStreamStudioEvents = createStreamStudioEvents;
})(typeof window !== 'undefined' ? window : globalThis);
