import { el } from '../api.js';

export function bindComputeView(ctx) {
  el('pol-worker-executor')?.addEventListener('change', updateExecutorVisibility);

  el('pol-dryrun-btn')?.addEventListener('click', () => submitComputePolicy(ctx, true));
  el('pol-apply-btn')?.addEventListener('click', () => submitComputePolicy(ctx, false));
}

export async function refreshCompute(ctx) {
  const policy = await ctx.api.getRuntimePolicy();
  ctx.state.runtimePolicy = policy;
  renderComputePolicy(policy, ctx.state.whoami);
}

export function extractComputePolicyViewModel(policy = {}) {
  const d = policy.dispatch || {};
  const m = policy.media || {};
  const abr = policy.abr_player || {};
  const ed = policy.edge_delivery || {};
  const ret = policy.retention || {};
  const sec = policy.security || {};

  return {
    version: policy.version ?? 0,
    topology: d.topology || 'embedded',
    workerExecutor: d.worker_executor || 'embedded',
    accel: d.accel || 'auto',
    maxConcurrentJobs: String(d.max_concurrent_jobs || 2),
    minFreeStagingGb: String(d.min_free_staging_gb ?? 1),
    workerImage: d.worker_image || '',
    k8sNamespace: d.k8s_namespace || '',
    k8sApiEndpoint: d.k8s_api_endpoint || '',
    ecsCluster: d.ecs_cluster || '',
    ecsTaskDefinition: d.ecs_task_definition || '',
    webhookUrl: d.webhook_url || '',
    profiles: Array.isArray(m.profiles) ? m.profiles : [],
    remuxIfCompatible: Boolean(m.remux_if_compatible),
    encryptionMode: m.encryption_mode || 'none',
    encodePreset: m.encode_preset || 'veryfast',
    ffmpegThreads: String(m.ffmpeg_threads ?? 0),
    maxFps: m.max_fps != null && Number(m.max_fps) > 0 ? String(m.max_fps) : '',
    segmentDurationSecs: String(m.segment_duration_secs ?? 4),
    gopSize: String(m.gop_size ?? 96),
    distributedChunking: Boolean(m.distributed_chunking),
    distributedSplitMinSecs: String(m.distributed_split_min_secs ?? 300),
    directSegmentUris: abr.direct_segment_uris !== false,
    cookieEnabled: abr.cookie_enabled !== false,
    defaultBandwidthBps: String(abr.default_bandwidth_bps ?? 8000000),
    minBufferSecs: String(abr.min_buffer_secs ?? 8),
    maxBufferSecs: String(abr.max_buffer_secs ?? 30),
    edgeSigningMode: ed.edge_signing_mode || '',
    edgeRedirect:
      ed.redirect_segments_to_public_url === true
        ? 'true'
        : ed.redirect_segments_to_public_url === false
          ? 'false'
          : '',
    edgeTtl: String(ed.signed_url_ttl_secs ?? 300),
    prefixBucket: String(ed.cloudfront_prefix_bucket_secs ?? 60),
    uploadRetentionHours: String(
      Math.max(1, Math.round((ret.upload_retention_secs ?? 172800) / 3600))
    ),
    enableUploadResumption: ret.enable_upload_resumption !== false,
    embedFrameAncestors: Array.isArray(sec.embed_frame_ancestors)
      ? sec.embed_frame_ancestors.join(', ')
      : '',
    cspExtraMediaOrigins: (sec.csp_extra_media_origins || []).join(', '),
    enableHsts: Boolean(sec.enable_hsts),
  };
}

export function buildComputeBatchPayload(formValues = {}, currentPolicy) {
  if (!currentPolicy || typeof currentPolicy !== 'object') {
    throw new Error('Runtime policy must be loaded before updating compute settings.');
  }
  const profiles = Array.isArray(formValues.profiles) ? formValues.profiles : [];
  if (!profiles.length) {
    throw new Error('Select at least one ABR profile (e.g. 720p, 360p).');
  }

  let parsedMaxFps = null;
  const rawMaxFps = formValues.max_fps !== undefined && formValues.max_fps !== null
    ? String(formValues.max_fps).trim()
    : '';
  if (rawMaxFps !== '') {
    const fpsNum = Number(rawMaxFps);
    if (!Number.isInteger(fpsNum) || fpsNum < 1 || fpsNum > 240) {
      throw new Error('max_fps must be an integer between 1 and 240 (or blank for source fps).');
    }
    parsedMaxFps = fpsNum;
  }

  const splitMinRaw = Number(formValues.distributed_split_min_secs ?? 300);
  if (!Number.isFinite(splitMinRaw) || splitMinRaw < 1) {
    throw new Error('distributed_split_min_secs must be at least 1 second.');
  }
  const distributedSplitMinSecs = Math.floor(splitMinRaw);
  const distributedChunking = Boolean(formValues.distributed_chunking);
  const directSegmentUris = formValues.direct_segment_uris !== false;
  const cookieEnabled = formValues.cookie_enabled !== false;

  const prevDispatch = currentPolicy.dispatch || {};
  const dispatchSpec = {
    ...prevDispatch,
    topology: formValues.topology || 'embedded',
    worker_executor: formValues.worker_executor || 'embedded',
    accel: formValues.accel || 'auto',
    max_concurrent_jobs: Math.max(1, Number(formValues.max_concurrent_jobs || 2)),
    min_free_staging_gb: Math.max(0, Number(formValues.min_free_staging_gb ?? 1)),
    worker_image: String(formValues.worker_image || '').trim() || null,
    k8s_namespace: String(formValues.k8s_namespace || '').trim() || null,
    k8s_api_endpoint: String(formValues.k8s_api_endpoint || '').trim() || null,
    ecs_cluster: String(formValues.ecs_cluster || '').trim() || null,
    ecs_task_definition: String(formValues.ecs_task_definition || '').trim() || null,
    webhook_url: String(formValues.webhook_url || '').trim() || null,
  };

  const currentAuth =
    currentPolicy.auth && typeof currentPolicy.auth === 'object' && currentPolicy.auth.mode
      ? currentPolicy.auth
      : null;
  const prevAbr = currentPolicy.abr_player || {};
  const prevRet = currentPolicy.retention || {};
  const prevSec = currentPolicy.security || {};
  const prevObs = currentPolicy.observability || {};
  const redirectVal = formValues.edge_redirect;

  const runtimeSpec = {
    ...(currentAuth ? { auth_idp: currentAuth } : {}),
    media_defaults: {
      ...(currentPolicy.media || {}),
      profiles,
      remux_if_compatible: Boolean(formValues.remux_if_compatible),
      encryption_mode: formValues.encryption_mode || 'none',
      encode_preset: formValues.encode_preset || 'veryfast',
      ffmpeg_threads: Math.max(0, Number(formValues.ffmpeg_threads || 0)),
      max_fps: parsedMaxFps,
      segment_duration_secs: Number(formValues.segment_duration_secs || 4),
      gop_size: Number(formValues.gop_size || 96),
      distributed_chunking: distributedChunking,
      distributed_split_min_secs: distributedSplitMinSecs,
    },
    abr_player: {
      ...prevAbr,
      direct_segment_uris: directSegmentUris,
      cookie_enabled: cookieEnabled,
      default_bandwidth_bps: Number(
        formValues.default_bandwidth_bps || prevAbr.default_bandwidth_bps || 8000000
      ),
      min_buffer_secs: Number(formValues.min_buffer_secs || prevAbr.min_buffer_secs || 8),
      max_buffer_secs: Number(formValues.max_buffer_secs || prevAbr.max_buffer_secs || 30),
    },
    edge_delivery: {
      edge_signing_mode: String(formValues.edge_signing_mode || '').trim() || null,
      signed_url_ttl_secs: Number(formValues.signed_url_ttl_secs || 300),
      cloudfront_prefix_bucket_secs: Number(formValues.cloudfront_prefix_bucket_secs ?? 60),
      redirect_segments_to_public_url:
        redirectVal === 'true' ? true : redirectVal === 'false' ? false : null,
    },
    retention: {
      ...prevRet,
      upload_retention_secs: Math.max(
        3600,
        Number(formValues.upload_retention_hours || 48) * 3600
      ),
      enable_upload_resumption: formValues.enable_upload_resumption !== false,
    },
    security: {
      ...prevSec,
      embed_frame_ancestors: String(formValues.embed_frame_ancestors || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean),
      csp_extra_media_origins: String(formValues.csp_extra_media_origins || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean),
      enable_hsts: Boolean(formValues.enable_hsts),
    },
    observability: prevObs,
    distributed_transcode: {
      enabled: distributedChunking,
      split_min_secs: distributedSplitMinSecs,
    },
    playback_plane: {
      cookie_enabled: cookieEnabled,
      suppress_unsigned_direct_urls: !directSegmentUris,
    },
  };

  return [
    {
      api_version: 'streamstudio.io/v1alpha2',
      kind: 'DispatchPolicy',
      metadata: { name: 'dispatch-policy' },
      spec: dispatchSpec,
    },
    {
      api_version: 'streamstudio.io/v1alpha2',
      kind: 'RuntimePolicy',
      metadata: { name: 'runtime-policy' },
      spec: runtimeSpec,
    },
  ];
}

export function renderComputePolicy(policy, whoami) {
  const canManage = whoami?.permissions?.manage_manifests === true;
  el('pol-apply-btn')?.classList.toggle('hidden', !canManage);
  if (!policy) return;

  const vm = extractComputePolicyViewModel(policy);
  if (el('pol-version-badge')) el('pol-version-badge').textContent = `v${vm.version}`;

  if (el('pol-topology')) el('pol-topology').value = vm.topology;
  if (el('pol-worker-executor')) el('pol-worker-executor').value = vm.workerExecutor;
  if (el('pol-accel')) el('pol-accel').value = vm.accel;
  if (el('pol-max-concurrent')) el('pol-max-concurrent').value = vm.maxConcurrentJobs;
  if (el('pol-min-staging')) el('pol-min-staging').value = vm.minFreeStagingGb;
  if (el('pol-worker-image')) el('pol-worker-image').value = vm.workerImage;
  if (el('pol-k8s-ns')) el('pol-k8s-ns').value = vm.k8sNamespace;
  if (el('pol-k8s-api')) el('pol-k8s-api').value = vm.k8sApiEndpoint;
  if (el('pol-ecs-cluster')) el('pol-ecs-cluster').value = vm.ecsCluster;
  if (el('pol-ecs-taskdef')) el('pol-ecs-taskdef').value = vm.ecsTaskDefinition;
  if (el('pol-webhook-url')) el('pol-webhook-url').value = vm.webhookUrl;

  const activeSet = new Set(vm.profiles.map((p) => p.toLowerCase()));
  document.querySelectorAll('input[name="pol-abr-profile"]').forEach((cb) => {
    cb.checked = activeSet.has(cb.value.toLowerCase());
  });
  if (el('pol-remux')) el('pol-remux').checked = vm.remuxIfCompatible;
  if (el('pol-encryption')) el('pol-encryption').value = vm.encryptionMode;
  if (el('pol-encode-preset')) el('pol-encode-preset').value = vm.encodePreset;
  if (el('pol-ffmpeg-threads')) el('pol-ffmpeg-threads').value = vm.ffmpegThreads;
  if (el('pol-max-fps')) el('pol-max-fps').value = vm.maxFps;
  if (el('pol-segment-duration')) el('pol-segment-duration').value = vm.segmentDurationSecs;
  if (el('pol-gop-size')) el('pol-gop-size').value = vm.gopSize;
  if (el('pol-distributed-chunking')) el('pol-distributed-chunking').checked = vm.distributedChunking;
  if (el('pol-distributed-split-min-secs')) {
    el('pol-distributed-split-min-secs').value = vm.distributedSplitMinSecs;
  }

  if (el('pol-direct-segments')) el('pol-direct-segments').checked = vm.directSegmentUris;
  if (el('pol-cookie-enabled')) el('pol-cookie-enabled').checked = vm.cookieEnabled;
  if (el('pol-edge-signing-mode')) el('pol-edge-signing-mode').value = vm.edgeSigningMode;
  if (el('pol-edge-redirect')) el('pol-edge-redirect').value = vm.edgeRedirect;
  if (el('pol-edge-ttl')) el('pol-edge-ttl').value = vm.edgeTtl;
  if (el('pol-prefix-bucket')) el('pol-prefix-bucket').value = vm.prefixBucket;
  if (el('pol-abr-bw')) el('pol-abr-bw').value = vm.defaultBandwidthBps;
  if (el('pol-abr-min-buf')) el('pol-abr-min-buf').value = vm.minBufferSecs;
  if (el('pol-abr-max-buf')) el('pol-abr-max-buf').value = vm.maxBufferSecs;
  if (el('pol-upload-retention-hours')) el('pol-upload-retention-hours').value = vm.uploadRetentionHours;
  if (el('pol-resumption')) el('pol-resumption').checked = vm.enableUploadResumption;
  if (el('pol-frame-ancestors')) el('pol-frame-ancestors').value = vm.embedFrameAncestors;
  if (el('pol-csp-media')) el('pol-csp-media').value = vm.cspExtraMediaOrigins;
  if (el('pol-enable-hsts')) el('pol-enable-hsts').checked = vm.enableHsts;

  updateExecutorVisibility();
}

function updateExecutorVisibility() {
  const exec = el('pol-worker-executor')?.value || 'embedded';
  el('pol-k8s-fields')?.classList.toggle('hidden', exec !== 'kubernetes_job');
  el('pol-ecs-fields')?.classList.toggle('hidden', exec !== 'ecs_task');
  el('pol-webhook-fields')?.classList.toggle(
    'hidden',
    exec !== 'external_webhook' && exec !== 'ecs_task'
  );
}

export async function submitComputePolicy(ctx, dryRun) {
  if (!ctx?.state?.runtimePolicy || !ctx.state.runtimePolicy.auth?.mode) {
    ctx?.notify?.('error', 'Runtime policy is not loaded yet; refresh before modifying compute settings.');
    return;
  }
  const profiles = Array.from(document.querySelectorAll('input[name="pol-abr-profile"]:checked')).map(
    (c) => c.value
  );
  let payload;
  try {
    payload = buildComputeBatchPayload(
      {
        topology: el('pol-topology')?.value,
        worker_executor: el('pol-worker-executor')?.value,
        accel: el('pol-accel')?.value,
        max_concurrent_jobs: el('pol-max-concurrent')?.value,
        min_free_staging_gb: el('pol-min-staging')?.value,
        worker_image: el('pol-worker-image')?.value,
        k8s_namespace: el('pol-k8s-ns')?.value,
        k8s_api_endpoint: el('pol-k8s-api')?.value,
        ecs_cluster: el('pol-ecs-cluster')?.value,
        ecs_task_definition: el('pol-ecs-taskdef')?.value,
        webhook_url: el('pol-webhook-url')?.value,
        profiles,
        remux_if_compatible: Boolean(el('pol-remux')?.checked),
        encryption_mode: el('pol-encryption')?.value,
        encode_preset: el('pol-encode-preset')?.value,
        ffmpeg_threads: el('pol-ffmpeg-threads')?.value,
        max_fps: el('pol-max-fps')?.value,
        segment_duration_secs: el('pol-segment-duration')?.value,
        gop_size: el('pol-gop-size')?.value,
        distributed_chunking: Boolean(el('pol-distributed-chunking')?.checked),
        distributed_split_min_secs: el('pol-distributed-split-min-secs')?.value,
        direct_segment_uris: el('pol-direct-segments') ? Boolean(el('pol-direct-segments').checked) : true,
        cookie_enabled: el('pol-cookie-enabled') ? Boolean(el('pol-cookie-enabled').checked) : true,
        default_bandwidth_bps: el('pol-abr-bw')?.value,
        min_buffer_secs: el('pol-abr-min-buf')?.value,
        max_buffer_secs: el('pol-abr-max-buf')?.value,
        edge_signing_mode: el('pol-edge-signing-mode')?.value,
        edge_redirect: el('pol-edge-redirect')?.value,
        signed_url_ttl_secs: el('pol-edge-ttl')?.value,
        cloudfront_prefix_bucket_secs: el('pol-prefix-bucket')?.value,
        upload_retention_hours: el('pol-upload-retention-hours')?.value,
        enable_upload_resumption: el('pol-resumption') ? Boolean(el('pol-resumption').checked) : true,
        embed_frame_ancestors: el('pol-frame-ancestors')?.value,
        csp_extra_media_origins: el('pol-csp-media')?.value,
        enable_hsts: Boolean(el('pol-enable-hsts')?.checked),
      },
      ctx.state.runtimePolicy
    );
  } catch (validationErr) {
    ctx.notify('error', validationErr.message);
    return;
  }

  try {
    const res = await ctx.api.batchManifests(payload, `dry_run=${dryRun ? 'true' : 'false'}`);
    el('pol-diff-panel')?.classList.remove('hidden');
    el('pol-diff-output').textContent = (res.diff_summary || ['No changes']).join('\n');
    el('pol-yaml-preview').textContent = res.redacted_yaml || '';
    if (!dryRun) {
      if (res.runtime_policy) {
        ctx.state.runtimePolicy = res.runtime_policy;
        renderComputePolicy(res.runtime_policy, ctx.state.whoami);
      }
      ctx.notify('ok', `Dispatch & Media policy updated (v${res.runtime_policy?.version ?? '?'}).`);
    } else {
      ctx.notify('info', 'Dry-run diff preview generated.');
    }
  } catch (err) {
    ctx.notify('error', `Policy update failed: ${err.message}`);
  }
}
