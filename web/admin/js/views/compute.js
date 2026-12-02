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

export function renderComputePolicy(policy, whoami) {
  const canManage = whoami?.permissions?.manage_manifests !== false;
  el('pol-apply-btn')?.classList.toggle('hidden', !canManage);
  if (!policy) return;

  el('pol-version-badge').textContent = `v${policy.version}`;
  const d = policy.dispatch || {};
  const m = policy.media || {};
  const abr = policy.abr_player || {};
  const ed = policy.edge_delivery || {};
  const ret = policy.retention || {};
  const sec = policy.security || {};

  el('pol-topology').value = d.topology || 'embedded';
  el('pol-worker-executor').value = d.worker_executor || 'embedded';
  el('pol-accel').value = d.accel || 'auto';
  el('pol-max-concurrent').value = String(d.max_concurrent_jobs || 2);
  el('pol-min-staging').value = String(d.min_free_staging_gb ?? 1);
  el('pol-worker-image').value = d.worker_image || '';
  el('pol-k8s-ns').value = d.k8s_namespace || '';
  el('pol-k8s-api').value = d.k8s_api_endpoint || '';
  el('pol-ecs-cluster').value = d.ecs_cluster || '';
  el('pol-ecs-taskdef').value = d.ecs_task_definition || '';
  el('pol-webhook-url').value = d.webhook_url || '';

  const activeSet = new Set((m.profiles || []).map((p) => p.toLowerCase()));
  document.querySelectorAll('input[name="pol-abr-profile"]').forEach((cb) => {
    cb.checked = activeSet.has(cb.value.toLowerCase());
  });
  el('pol-remux').checked = Boolean(m.remux_if_compatible);
  el('pol-encryption').value = m.encryption_mode || 'none';
  el('pol-encode-preset').value = m.encode_preset || 'veryfast';
  el('pol-ffmpeg-threads').value = String(m.ffmpeg_threads ?? 0);
  if (el('pol-segment-duration')) {
    el('pol-segment-duration').value = String(m.segment_duration_secs ?? 4);
  }
  if (el('pol-gop-size')) {
    el('pol-gop-size').value = String(m.gop_size ?? 96);
  }

  if (el('pol-direct-segments')) {
    el('pol-direct-segments').checked = abr.direct_segment_uris !== false;
  }
  if (el('pol-edge-signing-mode')) {
    el('pol-edge-signing-mode').value = ed.edge_signing_mode || '';
  }
  if (el('pol-edge-redirect')) {
    el('pol-edge-redirect').value =
      ed.redirect_segments_to_public_url === true
        ? 'true'
        : ed.redirect_segments_to_public_url === false
          ? 'false'
          : '';
  }
  if (el('pol-edge-ttl')) {
    el('pol-edge-ttl').value = String(ed.signed_url_ttl_secs ?? 300);
  }
  if (el('pol-prefix-bucket')) {
    el('pol-prefix-bucket').value = String(ed.cloudfront_prefix_bucket_secs ?? 60);
  }
  if (el('pol-abr-bw')) {
    el('pol-abr-bw').value = String(abr.default_bandwidth_bps ?? 8000000);
  }
  if (el('pol-abr-min-buf')) {
    el('pol-abr-min-buf').value = String(abr.min_buffer_secs ?? 8);
  }
  if (el('pol-abr-max-buf')) {
    el('pol-abr-max-buf').value = String(abr.max_buffer_secs ?? 30);
  }
  if (el('pol-upload-retention-hours')) {
    el('pol-upload-retention-hours').value = String(
      Math.max(1, Math.round((ret.upload_retention_secs ?? 172800) / 3600))
    );
  }
  if (el('pol-resumption')) {
    el('pol-resumption').checked = ret.enable_upload_resumption !== false;
  }
  if (el('pol-frame-ancestors')) {
    el('pol-frame-ancestors').value = Array.isArray(sec.embed_frame_ancestors)
      ? sec.embed_frame_ancestors.join(', ')
      : '';
  }
  if (el('pol-csp-media')) {
    el('pol-csp-media').value = (sec.csp_extra_media_origins || []).join(', ');
  }
  if (el('pol-enable-hsts')) {
    el('pol-enable-hsts').checked = Boolean(sec.enable_hsts);
  }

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

async function submitComputePolicy(ctx, dryRun) {
  const profiles = Array.from(document.querySelectorAll('input[name="pol-abr-profile"]:checked')).map(
    (c) => c.value
  );
  if (!profiles.length) {
    ctx.notify('error', 'Select at least one ABR profile (e.g. 720p, 360p).');
    return;
  }

  const prevDispatch = ctx.state.runtimePolicy?.dispatch || {};
  const dispatchSpec = {
    ...prevDispatch,
    topology: el('pol-topology').value,
    worker_executor: el('pol-worker-executor').value,
    accel: el('pol-accel').value,
    max_concurrent_jobs: Number(el('pol-max-concurrent').value || 2),
    min_free_staging_gb: Number(el('pol-min-staging').value || 1),
    worker_image: el('pol-worker-image').value.trim() || null,
    k8s_namespace: el('pol-k8s-ns').value.trim() || null,
    k8s_api_endpoint: el('pol-k8s-api').value.trim() || null,
    ecs_cluster: el('pol-ecs-cluster').value.trim() || null,
    ecs_task_definition: el('pol-ecs-taskdef').value.trim() || null,
    webhook_url: el('pol-webhook-url').value.trim() || null,
  };

  const currentPolicy = ctx.state.runtimePolicy || {};
  const currentAuth = currentPolicy.auth || { mode: 'disabled' };
  const prevAbr = currentPolicy.abr_player || {};
  const prevRet = currentPolicy.retention || {};
  const prevSec = currentPolicy.security || {};
  const prevObs = currentPolicy.observability || {};
  const redirectVal = el('pol-edge-redirect')?.value;

  const runtimeSpec = {
    auth_idp: currentAuth,
    media_defaults: {
      ...(currentPolicy.media || {}),
      profiles,
      remux_if_compatible: Boolean(el('pol-remux').checked),
      encryption_mode: el('pol-encryption').value || 'none',
      encode_preset: el('pol-encode-preset').value || 'veryfast',
      ffmpeg_threads: Math.max(0, Number(el('pol-ffmpeg-threads').value || 0)),
      segment_duration_secs: Number(el('pol-segment-duration')?.value || 4),
      gop_size: Number(el('pol-gop-size')?.value || 96),
    },
    abr_player: {
      ...prevAbr,
      direct_segment_uris: el('pol-direct-segments') ? Boolean(el('pol-direct-segments').checked) : true,
      default_bandwidth_bps: Number(el('pol-abr-bw')?.value || prevAbr.default_bandwidth_bps || 8000000),
      min_buffer_secs: Number(el('pol-abr-min-buf')?.value || prevAbr.min_buffer_secs || 8),
      max_buffer_secs: Number(el('pol-abr-max-buf')?.value || prevAbr.max_buffer_secs || 30),
    },
    edge_delivery: {
      edge_signing_mode: el('pol-edge-signing-mode')?.value.trim() || null,
      signed_url_ttl_secs: Number(el('pol-edge-ttl')?.value || 300),
      cloudfront_prefix_bucket_secs: Number(el('pol-prefix-bucket')?.value ?? 60),
      redirect_segments_to_public_url:
        redirectVal === 'true' ? true : redirectVal === 'false' ? false : null,
    },
    retention: {
      ...prevRet,
      upload_retention_secs: Math.max(
        3600,
        Number(el('pol-upload-retention-hours')?.value || 48) * 3600
      ),
      enable_upload_resumption: el('pol-resumption') ? Boolean(el('pol-resumption').checked) : true,
    },
    security: {
      ...prevSec,
      embed_frame_ancestors: (el('pol-frame-ancestors')?.value || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean),
      csp_extra_media_origins: (el('pol-csp-media')?.value || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean),
      enable_hsts: Boolean(el('pol-enable-hsts')?.checked),
    },
    observability: prevObs,
  };

  const payload = [
    {
      api_version: 'streamstudio.io/v1alpha1',
      kind: 'DispatchPolicy',
      metadata: { name: 'dispatch-policy' },
      spec: dispatchSpec,
    },
    {
      api_version: 'streamstudio.io/v1alpha1',
      kind: 'RuntimePolicy',
      metadata: { name: 'runtime-policy' },
      spec: runtimeSpec,
    },
  ];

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
