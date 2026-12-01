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

  const dispatchSpec = {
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

  const currentAuth = ctx.state.runtimePolicy?.auth || { mode: 'disabled' };
  const runtimeSpec = {
    auth_idp: currentAuth,
    media_defaults: {
      profiles,
      remux_if_compatible: Boolean(el('pol-remux').checked),
      encryption_mode: el('pol-encryption').value || 'none',
      encode_preset: el('pol-encode-preset').value || 'veryfast',
      ffmpeg_threads: Math.max(0, Number(el('pol-ffmpeg-threads').value || 0)),
    },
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
