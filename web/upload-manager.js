/**
 * Stream Studio Client Upload & Dynamic Storage Utilities
 * UMD module runnable in both browser `<script defer>` and Node `--test`.
 */
(function (root) {
  'use strict';

  function normalizeStorageLocation(raw) {
    const val = String(raw || '').trim().toLowerCase();
    return val || 'local';
  }

  function storageBadgeInfo(raw) {
    const loc = normalizeStorageLocation(raw);
    if (loc === 'r2') {
      return { loc, label: 'Cloudflare R2', shortLabel: 'R2', className: 'storage-r2' };
    }
    if (loc === 's3') {
      return { loc, label: 'Amazon S3', shortLabel: 'S3', className: 'storage-s3' };
    }
    if (loc === 'gcs') {
      return { loc, label: 'Google Cloud Storage', shortLabel: 'GCS', className: 'storage-s3' };
    }
    if (loc === 'azblob') {
      return { loc, label: 'Azure Blob Storage', shortLabel: 'AzBlob', className: 'storage-s3' };
    }
    if (loc === 'local') {
      return { loc, label: 'EC2 Local', shortLabel: 'Local', className: 'storage-local' };
    }
    const display = String(raw || loc).trim() || loc;
    return { loc, label: display, shortLabel: display, className: 'storage-s3' };
  }

  function buildStorageTargetOptions({ healthBackend = 'local', profiles = [], status = null, videos = [] } = {}) {
    const seen = new Map();
    const defaultId = normalizeStorageLocation(
      (status && status.active_default_target) || healthBackend || 'local',
    );

    seen.set('auto', {
      value: 'auto',
      label: `Default (${storageBadgeInfo(defaultId).label} · ${defaultId})`,
      isDefault: true,
    });

    const addOption = (id, label, isDefault = false) => {
      const key = normalizeStorageLocation(id);
      if (!key || key === 'auto') return;
      if (!seen.has(key)) {
        seen.set(key, {
          value: key,
          label: label || `${storageBadgeInfo(key).label} (${key})`,
          isDefault: Boolean(isDefault || key === defaultId),
        });
      }
    };

    if (Array.isArray(profiles)) {
      for (const p of profiles) {
        if (p && p.enabled === false) continue;
        if (!p || !p.id) continue;
        const providerTag = p.provider ? `${p.provider.toUpperCase()} · ` : '';
        const baseLabel = p.label ? `${p.label} (${providerTag}${p.id})` : `${storageBadgeInfo(p.provider || p.id).label} (${p.id})`;
        addOption(p.id, p.is_default ? `${baseLabel} ★` : baseLabel, Boolean(p.is_default));
      }
    }

    if (status && Array.isArray(status.available_targets)) {
      for (const target of status.available_targets) {
        addOption(target);
      }
    }
    if (status && status.r2 && status.r2.configured) {
      addOption('r2', 'Cloudflare R2 (r2)');
    }

    addOption(defaultId);

    if (Array.isArray(videos)) {
      for (const v of videos) {
        if (v && v.storage_location) {
          addOption(v.storage_location);
        }
      }
    }

    return Array.from(seen.values());
  }

  function buildStorageFilterItems(videos = [], knownTargets = []) {
    const counts = new Map();
    for (const v of videos) {
      const loc = normalizeStorageLocation(v && v.storage_location);
      counts.set(loc, (counts.get(loc) || 0) + 1);
    }
    for (const target of knownTargets) {
      const loc = normalizeStorageLocation(target);
      if (loc !== 'auto' && !counts.has(loc)) {
        counts.set(loc, 0);
      }
    }
    const items = [{ value: 'all', label: 'All', count: videos.length }];
    for (const [loc, count] of counts.entries()) {
      items.push({ value: loc, label: storageBadgeInfo(loc).shortLabel, count });
    }
    return items;
  }

  function computePipelineStepIndex(status, stageDetail = '', progressPct = 0) {
    const s = String(status || '').toLowerCase();
    const detail = String(stageDetail || '').toLowerCase();
    if (s === 'ready') return 5;
    if (s === 'failed' || s === 'cancelled' || s === 'deleting' || s === 'deleted') {
      if (detail.includes('package')) return 4;
      if (detail.includes('transcod')) return 3;
      if (detail.includes('probe')) return 2;
      if (detail.includes('queue')) return 1;
      return 0;
    }
    if (s === 'uploading') return 0;
    if (s === 'queued') return 1;
    if (detail.includes('upload_artifact') || detail.includes('packag') || progressPct >= 88) return 4;
    if (detail.includes('transcod') || progressPct >= 15) return 3;
    if (detail.includes('prob') || detail.includes('download')) return 2;
    return 1;
  }

  const MULTIPART_PARTS_STORAGE_PREFIX = 'stream_multipart_parts_v1:';

  function resolvePartStorage(explicitStorage = null) {
    if (explicitStorage && typeof explicitStorage.getItem === 'function' && typeof explicitStorage.setItem === 'function') {
      return explicitStorage;
    }
    try {
      if (typeof root !== 'undefined' && root && root.localStorage && typeof root.localStorage.getItem === 'function') {
        return root.localStorage;
      }
    } catch {
      // Ignore storage access errors (e.g. sandboxed iframe / private mode).
    }
    try {
      if (typeof root !== 'undefined' && root && root.sessionStorage && typeof root.sessionStorage.getItem === 'function') {
        return root.sessionStorage;
      }
    } catch {
      // Ignore storage access errors.
    }
    return null;
  }

  function partStorageKey(uploadId) {
    const cleanId = String(uploadId || '').trim();
    return cleanId ? `${MULTIPART_PARTS_STORAGE_PREFIX}${encodeURIComponent(cleanId)}` : '';
  }

  function normalizePartRecord(rec) {
    if (!rec || !Number.isInteger(rec.part_number) || rec.part_number < 1 || !rec.etag) {
      return null;
    }
    return {
      part_number: rec.part_number,
      etag: String(rec.etag),
      size_bytes: Number(rec.size_bytes) || 0,
    };
  }

  function loadPersistedUploadParts(uploadId, explicitStorage = null, { partBytes = null, totalBytes = null } = {}) {
    const key = partStorageKey(uploadId);
    const store = resolvePartStorage(explicitStorage);
    if (!key || !store) return [];
    try {
      const raw = store.getItem(key);
      if (!raw) return [];
      const parsed = JSON.parse(raw);
      let rawList = [];
      if (Array.isArray(parsed)) {
        rawList = parsed;
      } else if (parsed && typeof parsed === 'object') {
        if (
          partBytes !== null
          && Number.isFinite(parsed.part_bytes)
          && parsed.part_bytes !== partBytes
        ) {
          return [];
        }
        if (
          totalBytes !== null
          && Number.isFinite(parsed.total_bytes)
          && parsed.total_bytes !== totalBytes
        ) {
          return [];
        }
        if (Array.isArray(parsed.parts)) {
          rawList = parsed.parts;
        }
      }
      const deduped = new Map();
      for (const item of rawList) {
        const norm = normalizePartRecord(item);
        if (norm) deduped.set(norm.part_number, norm);
      }
      return Array.from(deduped.values()).sort((a, b) => a.part_number - b.part_number);
    } catch {
      return [];
    }
  }

  function savePersistedUploadParts(uploadId, records, { partBytes = null, totalBytes = null } = {}, explicitStorage = null) {
    const key = partStorageKey(uploadId);
    const store = resolvePartStorage(explicitStorage);
    if (!key || !store) return false;
    try {
      const deduped = new Map();
      for (const item of (Array.isArray(records) ? records : [])) {
        const norm = normalizePartRecord(item);
        if (norm) deduped.set(norm.part_number, norm);
      }
      const payload = {
        part_bytes: Number.isFinite(partBytes) ? partBytes : null,
        total_bytes: Number.isFinite(totalBytes) ? totalBytes : null,
        parts: Array.from(deduped.values()).sort((a, b) => a.part_number - b.part_number),
      };
      store.setItem(key, JSON.stringify(payload));
      return true;
    } catch {
      return false;
    }
  }

  function clearPersistedUploadParts(uploadId, explicitStorage = null) {
    const key = partStorageKey(uploadId);
    const store = resolvePartStorage(explicitStorage);
    if (!key || !store || typeof store.removeItem !== 'function') return false;
    try {
      store.removeItem(key);
      return true;
    } catch {
      return false;
    }
  }

  async function uploadMultipartPartsConcurrently({
    file,
    created,
    partBytes = 8 * 1024 * 1024,
    concurrency = 4,
    maxAttemptsPerPart = 3,
    apiFetchFn,
    putPartFn,
    onProgress,
    reportProgressFn,
    isPausedFn = () => false,
    signal = null,
    sleepFn = (ms) => new Promise((r) => setTimeout(r, ms)),
    storage = null,
  }) {
    if (!file || !created || !created.parts_url) {
      throw new Error('Missing file or multipart upload session metadata');
    }
    const totalBytes = file.size;
    const totalParts = Math.max(1, Math.ceil(totalBytes / partBytes));
    const persistedRecords = loadPersistedUploadParts(created.upload_id, storage, {
      partBytes,
      totalBytes,
    });
    const priorRecords = Array.isArray(created.uploaded_part_records)
      ? created.uploaded_part_records
      : [];
    const partResultsMap = new Map();
    for (const rec of [...persistedRecords, ...priorRecords]) {
      const norm = normalizePartRecord(rec);
      if (norm) {
        partResultsMap.set(norm.part_number, norm);
      }
    }
    const completedSet = new Set(Array.isArray(created.uploaded_parts) ? created.uploaded_parts : []);
    for (const pn of partResultsMap.keys()) {
      completedSet.add(pn);
    }
    const missing = [];
    for (let p = 1; p <= totalParts; p += 1) {
      if (!completedSet.has(p)) {
        missing.push(p);
      }
    }

    let uploadedBytes = 0;
    for (const pn of completedSet) {
      const rec = partResultsMap.get(pn);
      if (rec && rec.size_bytes > 0) {
        uploadedBytes += rec.size_bytes;
      } else {
        const start = (pn - 1) * partBytes;
        const end = Math.min(totalBytes, start + partBytes);
        uploadedBytes += Math.max(0, end - start);
      }
    }
    uploadedBytes = Math.min(totalBytes, uploadedBytes);
    let lastReportAt = 0;
    let lastReportedPct = -10;

    const maybeReportServerProgress = async (force = false, stageDetail = 'uploading_parts') => {
      if (typeof reportProgressFn !== 'function') return;
      const pct = totalBytes > 0 ? Math.min(100, Math.round((uploadedBytes / totalBytes) * 100)) : 100;
      const now = Date.now();
      if (!force && (now - lastReportAt) < 1500 && (pct - lastReportedPct) < 5) {
        return;
      }
      lastReportAt = now;
      lastReportedPct = pct;
      try {
        await reportProgressFn(uploadedBytes, pct, stageDetail);
      } catch {
        // Non-fatal telemetry heartbeat
      }
    };

    if (typeof onProgress === 'function') {
      onProgress(uploadedBytes, totalBytes, `Multipart upload (${completedSet.size}/${totalParts} parts cached)…`);
    }

    const presignParts = async (partNumbers) => {
      const partSizes = {};
      for (const pn of partNumbers) {
        const start = (pn - 1) * partBytes;
        const end = Math.min(totalBytes, start + partBytes);
        partSizes[pn] = end - start;
      }
      const res = await apiFetchFn(created.parts_url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ part_numbers: partNumbers, part_sizes: partSizes }),
      });
      if (!res.ok) {
        const txt = typeof res.text === 'function' ? await res.text() : '';
        throw new Error(`POST parts failed (${res.status}): ${txt}`);
      }
      const parsed = await res.json();
      const map = new Map();
      for (const t of (parsed.urls || [])) {
        map.set(t.part_number, t);
      }
      return map;
    };

    const batchSize = Math.max(concurrency * 2, 8);
    const workerCount = Math.max(1, Math.min(6, concurrency));

    try {
      for (let i = 0; i < missing.length; i += batchSize) {
        if (isPausedFn() || (signal && signal.aborted)) {
          throw Object.assign(new Error('Aborted'), { name: 'AbortError' });
        }
        const batch = missing.slice(i, i + batchSize);
        const signedMap = await presignParts(batch);
        let cursor = 0;

        const workerFn = async () => {
          while (cursor < batch.length) {
            if (isPausedFn() || (signal && signal.aborted)) {
              throw Object.assign(new Error('Aborted'), { name: 'AbortError' });
            }
            const pn = batch[cursor];
            cursor += 1;
            let target = signedMap.get(pn);
            if (!target) continue;

            const start = (pn - 1) * partBytes;
            const end = Math.min(totalBytes, start + partBytes);
            const blob = file.slice(start, end);
            const partSize = end - start;

            let lastErr = null;
            let etag = null;
            for (let attempt = 1; attempt <= maxAttemptsPerPart; attempt += 1) {
              if (isPausedFn() || (signal && signal.aborted)) {
                throw Object.assign(new Error('Aborted'), { name: 'AbortError' });
              }
              try {
                const putRes = await putPartFn(target, blob, { signal });
                if (putRes.ok) {
                  const rawEtag =
                    putRes.headers && typeof putRes.headers.get === 'function'
                      ? putRes.headers.get('etag') || putRes.headers.get('ETag')
                      : null;
                  const cleanEtag = rawEtag ? String(rawEtag).trim() : '';
                  if (!cleanEtag) {
                    throw Object.assign(
                      new Error(`Part ${pn} response is missing exposed CORS ETag header`),
                      { nonRetryable: true },
                    );
                  }
                  etag = cleanEtag;
                  lastErr = null;
                  break;
                }
                if (putRes.status === 403 && attempt < maxAttemptsPerPart) {
                  const refreshed = await presignParts([pn]);
                  if (refreshed.has(pn)) {
                    target = refreshed.get(pn);
                  }
                }
                const retryable =
                  putRes.status >= 500 ||
                  putRes.status === 403 ||
                  putRes.status === 408 ||
                  putRes.status === 429;
                lastErr = Object.assign(
                  new Error(`Part ${pn} HTTP ${putRes.status}`),
                  { nonRetryable: !retryable },
                );
                if (!retryable) {
                  break;
                }
              } catch (err) {
                lastErr = err;
                if (err && (err.name === 'AbortError' || err.nonRetryable)) {
                  break;
                }
              }
              if (attempt < maxAttemptsPerPart) {
                await sleepFn(400 * (2 ** (attempt - 1)));
              }
            }
            if (lastErr) {
              throw lastErr;
            }

            const record = { part_number: pn, etag, size_bytes: partSize };
            partResultsMap.set(pn, record);
            if (Array.isArray(created.uploaded_parts) && !created.uploaded_parts.includes(pn)) {
              created.uploaded_parts.push(pn);
            }
            if (!Array.isArray(created.uploaded_part_records)) {
              created.uploaded_part_records = [];
            }
            const existingIdx = created.uploaded_part_records.findIndex(
              (r) => r && r.part_number === pn,
            );
            if (existingIdx >= 0) {
              created.uploaded_part_records[existingIdx] = record;
            } else {
              created.uploaded_part_records.push(record);
            }
            savePersistedUploadParts(
              created.upload_id,
              Array.from(partResultsMap.values()),
              { partBytes, totalBytes },
              storage,
            );
            uploadedBytes = Math.min(totalBytes, uploadedBytes + partSize);
            if (typeof onProgress === 'function') {
              onProgress(
                uploadedBytes,
                totalBytes,
                `Uploaded part ${partResultsMap.size}/${totalParts} (${workerCount}x concurrent)…`,
              );
            }
            await maybeReportServerProgress(false, `multipart_part_${pn}`);
          }
        };

        await Promise.all(Array.from({ length: Math.min(workerCount, batch.length) }, () => workerFn()));
      }
    } catch (err) {
      if (err && err.name === 'AbortError' && !isPausedFn()) {
        clearPersistedUploadParts(created.upload_id, storage);
      }
      throw err;
    }

    const partResults = Array.from(partResultsMap.values()).sort((a, b) => a.part_number - b.part_number);
    await maybeReportServerProgress(true, 'finalizing_multipart');
    return {
      parts: partResults,
      uploadedBytes,
      totalParts,
    };
  }

  const exported = {
    normalizeStorageLocation,
    storageBadgeInfo,
    buildStorageTargetOptions,
    buildStorageFilterItems,
    computePipelineStepIndex,
    loadPersistedUploadParts,
    savePersistedUploadParts,
    clearPersistedUploadParts,
    uploadMultipartPartsConcurrently,
  };

  root.StreamUploadManager = exported;
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = exported;
  }
})(typeof globalThis !== 'undefined' ? globalThis : window);
