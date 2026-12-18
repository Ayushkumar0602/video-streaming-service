/**
 * Stream Studio tus/Presigned/Multipart Upload Controller
 * Loaded via `<script defer>` before `web/app.js`.
 */
(function (root) {
  'use strict';

  function createStreamStudioUpload(ctx) {
    const { state, dom } = ctx;

  function setSelectedFile(file) {
    state.upload.file = file || null;
    if (file) {
      dom.selectedFileLabel.textContent = `${file.name} (${ctx.formatBytes(file.size)})`;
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
    dom.uploadBytesLabel.textContent = `${ctx.formatBytes(offset)} / ${ctx.formatBytes(total)} (${pct}%)`;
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
      const res = await ctx.apiFetch('/v1/videos', { method: 'OPTIONS' });
      const tusVer = res.headers.get('tus-version') || '—';
      const tusExt = res.headers.get('tus-extension') || '—';
      const tusMax = res.headers.get('tus-max-size') || '—';
      ctx.logEvent('ok', `OPTIONS /v1/videos -> ${res.status} (tus-version=${tusVer}, ext=${tusExt}, max=${tusMax})`, 'network');
    } catch (err) {
      ctx.logEvent('err', `OPTIONS /v1/videos failed: ${err.message}`, 'error');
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
        createHeaders['Tus-Resumable'] = ctx.TUS_VERSION;
      }
      const createRes = await ctx.apiFetch('/v1/videos', {
        method: 'POST',
        headers: createHeaders,
        body: JSON.stringify(payload),
      });

      if (!createRes.ok) {
        const msg = await ctx.safeReadErrorMessage(createRes);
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
        ctx.logEvent('ok', `Resumed upload ${created.upload_id} for video ${created.video_id} at ${state.upload.offset}/${file.size} bytes`, 'network');
      } else {
        ctx.logEvent('ok', `Created video ${created.video_id} (upload ${created.upload_id}, method=${created.upload_method || mode}, storage=${created.storage_location})`, 'network');
      }

      if (created.upload_method === 'multipart_presigned' && created.parts_url) {
        await uploadViaMultipartPresigned(created, file);
      } else if (mode === 'presigned' && created.presigned_put) {
        await uploadViaPresignedPut(created, file);
      } else if (mode === 'put' && !created.resumed) {
        await ctx.uploadViaSinglePut(state.upload.uploadUrl, file, created.video_id);
      } else {
        await runTusChunkLoop();
      }
    } catch (err) {
      if (err.name === 'AbortError' || state.upload.paused) {
        updateUploadProgress(state.upload.offset, file.size, 'Paused');
        ctx.logEvent('warn', `Upload paused at offset ${state.upload.offset} bytes`, 'network');
      } else {
        updateUploadProgress(state.upload.offset, file.size, `Error: ${err.message}`);
        ctx.logEvent('err', `Upload failed: ${err.message}`, 'error');
      }
      state.upload.inFlight = false;
      updateUploadButtons();
    }
  }

  async function reportClientUploadProgress(uploadId, receivedBytes, progressPct, stageDetail) {
    if (!uploadId) return;
    await ctx.apiFetch(`/v1/uploads/${encodeURIComponent(uploadId)}/progress`, {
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
    const compRes = await ctx.apiFetch(completePath, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ parts: result.parts }),
    });
    if (!compRes.ok) {
      const msg = await ctx.safeReadErrorMessage(compRes);
      throw new Error(`Complete multipart failed (${compRes.status}): ${msg}`);
    }
    window.StreamUploadManager?.clearPersistedUploadParts?.(created.upload_id);
    state.upload.inFlight = false;
    updateUploadButtons();
    updateUploadProgress(file.size, file.size, 'Upload queued for processing');
    ctx.logEvent('ok', `Multipart presigned upload (${result.totalParts} parts, 4x parallel) completed for ${created.video_id}`, 'network');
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
            const compRes = await ctx.apiFetch(completePath, { method: 'POST' });
            if (!compRes.ok) {
              const msg = await ctx.safeReadErrorMessage(compRes);
              throw new Error(`POST ${completePath} -> ${compRes.status}: ${msg}`);
            }
            state.upload.inFlight = false;
            updateUploadProgress(file.size, file.size, 'Direct upload complete (queued)');
            ctx.logEvent('ok', `Direct presigned PUT + complete_upload succeeded for ${created.video_id}`, 'network');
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

      updateUploadProgress(start, file.size, `PATCH tus chunk (${ctx.formatBytes(end - start)})…`);

      const patchRes = await ctx.apiFetch(state.upload.uploadUrl, {
        method: 'PATCH',
        headers: {
          'Tus-Resumable': ctx.TUS_VERSION,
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
          ctx.logEvent('warn', `PATCH 409 Conflict — recovering server offset ${serverOffset}`, 'network');
          state.upload.offset = serverOffset;
          continue;
        }
        throw new Error('PATCH 409 Conflict without valid Upload-Offset');
      }

      if (patchRes.status !== 204 && !patchRes.ok) {
        const msg = await ctx.safeReadErrorMessage(patchRes);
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
      ctx.logEvent('info', `PATCH ${state.upload.uploadUrl} -> ${patchRes.status} (offset=${state.upload.offset}/${file.size})`, 'network');
    } while (state.upload.offset < file.size);

    state.upload.inFlight = false;
    state.upload.paused = false;
    updateUploadButtons();
    ctx.logEvent('ok', `tus upload finished for video ${state.upload.videoId}`, 'network');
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
      const headRes = await ctx.apiFetch(state.upload.uploadUrl, {
        method: 'HEAD',
        headers: { 'Tus-Resumable': ctx.TUS_VERSION },
      });
      if (!headRes.ok) {
        const msg = await ctx.safeReadErrorMessage(headRes);
        throw new Error(`HEAD ${state.upload.uploadUrl} -> ${headRes.status}: ${msg}`);
      }
      const offsetHdr = Number.parseInt(headRes.headers.get('upload-offset') || '0', 10);
      const lenHdr = Number.parseInt(headRes.headers.get('upload-length') || String(state.upload.file.size), 10);
      state.upload.offset = Number.isFinite(offsetHdr) ? offsetHdr : 0;
      updateUploadProgress(state.upload.offset, lenHdr, 'Resuming from HEAD offset…');
      ctx.logEvent('ok', `HEAD ${state.upload.uploadUrl} -> offset=${state.upload.offset}/${lenHdr}`, 'network');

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
      ctx.logEvent('err', `Resume failed: ${err.message}`, 'error');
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
          ctx.apiFetch(`/streams/${encodeURIComponent(videoId)}/master.m3u8`),
          ctx.apiFetch(`/v1/videos/${encodeURIComponent(videoId)}`),
        ]);

        if (streamRes.status === 202) {
          const accepted = await streamRes.json().catch(() => ({}));
          const retryAfter = streamRes.headers.get('retry-after') || '2';
          const pct = accepted.progress_pct ?? 0;
          const stageLabel = accepted.stage_detail ? `${accepted.status || 'processing'}: ${accepted.stage_detail}` : (accepted.status || 'processing');
          updateTranscodeProgress(`${stageLabel} (202 Retry-After: ${retryAfter}s)`, pct, accepted.status || 'processing');
          ctx.logEvent('info', `GET /streams/${videoId}/master.m3u8 -> 202 (${stageLabel}, ${pct}%)`, 'network');
        }

        if (metaRes.ok) {
          const video = await metaRes.json();
          if (video.status === 'ready') {
            updateTranscodeProgress('ready', 100, 'ready');
            ctx.logEvent('ok', `Video ${videoId} is READY — loading player`, 'general');
            await ctx.pollSystemState(false);
            ctx.switchTab('watch');
            await ctx.selectVideo(videoId);
            return;
          }
          if (video.status === 'failed') {
            updateTranscodeProgress(`failed: ${video.error_message || 'unknown error'}`, video.progress_pct, 'failed');
            ctx.logEvent('err', `Video ${videoId} transcode FAILED: ${video.error_message || 'unknown'}`, 'error');
            await ctx.pollSystemState(false);
            return;
          }
          const stageText = video.stage_detail ? `${video.status}: ${video.stage_detail}` : video.status;
          updateTranscodeProgress(stageText, video.progress_pct, video.status);
        } else if (metaRes.status === 404) {
          updateTranscodeProgress('deleted / cancelled', 0);
          return;
        }
      } catch (err) {
        ctx.logEvent('warn', `Transcode poll error: ${err.message}`, 'network');
      }

      state.transcodePollTimer = setTimeout(tick, 1500);
    };

    tick();
  }


    return { beginTranscodeTracking, computeFileFingerprint, pauseUpload, probeTusOptions, reportClientUploadProgress, resetUploadTester, resumeUpload, runTusChunkLoop, setSelectedFile, startUpload, stopTranscodePolling, updateTranscodeProgress, updateUploadButtons, updateUploadProgress, uploadViaMultipartPresigned, uploadViaPresignedPut };
  }

  root.createStreamStudioUpload = createStreamStudioUpload;
})(typeof window !== 'undefined' ? window : globalThis);
