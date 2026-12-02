import { copyText, el, escapeHtml, fmtDate } from '../api.js';

export function bindStorageView(ctx) {
  el('sp-new-btn')?.addEventListener('click', () => openStorageForm(ctx, null));
  el('sp-cancel-btn')?.addEventListener('click', () => {
    el('sp-form-card')?.classList.add('hidden');
  });

  el('sp-provider')?.addEventListener('change', () => updateProviderHints());

  el('sp-form')?.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const id = el('sp-id').value.trim();
    const provider = el('sp-provider').value;
    const bucket = el('sp-bucket').value.trim();
    const endpoint = el('sp-endpoint').value.trim() || null;
    const region = el('sp-region').value.trim() || null;
    const account_id = provider === 'r2' ? el('sp-account-id').value.trim() || null : null;
    const public_base_url = el('sp-public-url').value.trim() || null;
    const tenant_id = el('sp-tenant-id').value.trim() || null;
    const upload_mode = el('sp-upload-mode')?.value.trim() || null;
    const edge_delivery = el('sp-edge-delivery')?.value.trim() || null;
    const ttlRaw = el('sp-signed-ttl')?.value.trim();
    const signed_url_ttl_secs = ttlRaw ? Number(ttlRaw) : null;
    const access_key_id = el('sp-access-key').value.trim();
    const secret_access_key = el('sp-secret-key').value.trim();
    const delete_raw_after_ready = Boolean(el('sp-delete-raw').checked);
    const is_default_upload = Boolean(el('sp-is-default').checked);
    const enabled = Boolean(el('sp-enabled').checked);
    const isEditing = Boolean(ctx.state.editingProfileId);

    if (!id || !bucket) {
      ctx.notify('error', 'Profile ID and Bucket are required.');
      return;
    }
    if (signed_url_ttl_secs !== null && (signed_url_ttl_secs < 15 || signed_url_ttl_secs > 3600)) {
      ctx.notify('error', 'Signed URL TTL must be between 15 and 3600 seconds.');
      return;
    }

    try {
      if (isEditing && !access_key_id && !secret_access_key) {
        await ctx.api.batchManifests(
          {
            api_version: 'streamstudio.io/v1alpha1',
            kind: 'StorageProfile',
            metadata: { name: id },
            spec: {
              id,
              tenant_id,
              provider,
              bucket,
              endpoint,
              region,
              account_id,
              public_base_url,
              upload_mode,
              edge_delivery,
              signed_url_ttl_secs,
              delete_raw_after_ready,
              is_default_upload,
              enabled,
              secret_ref: `secret://profile/${id}`,
            },
          },
          'dry_run=false'
        );
        ctx.notify('ok', `Updated storage profile "${id}" (credentials unchanged).`);
      } else {
        if (!access_key_id || !secret_access_key) {
          ctx.notify('error', 'Access Key ID and Secret Access Key are required.');
          return;
        }
        await ctx.api.upsertStorageProfile(id, {
          id,
          tenant_id,
          provider,
          account_id,
          endpoint,
          bucket,
          region,
          access_key_id,
          secret_access_key,
          public_base_url,
          upload_mode,
          edge_delivery,
          signed_url_ttl_secs,
          delete_raw_after_ready,
          is_default_upload,
          enabled,
        });
        ctx.notify('ok', `Verified & saved storage profile "${id}".`);
      }
      el('sp-form-card')?.classList.add('hidden');
      await refreshStorage(ctx);
    } catch (err) {
      ctx.notify('error', `Storage save failed: ${err.message}`);
    }
  });

  el('sp-tbody')?.addEventListener('click', async (ev) => {
    const btn = ev.target.closest('button[data-sp-action]');
    if (!btn) return;
    const action = btn.getAttribute('data-sp-action');
    const id = btn.getAttribute('data-sp-id');
    const profile = (ctx.state.storageProfiles || []).find((p) => p.id === id);

    if (action === 'edit' && profile) {
      openStorageForm(ctx, profile);
    } else if (action === 'test') {
      try {
        const res = await ctx.api.testStorageProfile(id);
        ctx.notify('ok', `${res.message} (${res.latency_ms} ms)`);
      } catch (err) {
        ctx.notify('error', `Probe failed for "${id}": ${err.message}`);
      }
    } else if (action === 'cors') {
      const origin = el('sp-probe-origin')?.value.trim() || window.location.origin;
      try {
        const report = await ctx.api.verifyPlayback(id, origin);
        renderPlaybackProbe(report);
      } catch (err) {
        ctx.notify('error', `CORS probe failed: ${err.message}`);
      }
    } else if (action === 'default') {
      try {
        await ctx.api.setDefaultStorage(id);
        ctx.notify('ok', `Default upload target switched to "${id}".`);
        await refreshStorage(ctx);
      } catch (err) {
        ctx.notify('error', `Failed to set default: ${err.message}`);
      }
    } else if (action === 'delete') {
      ctx.confirm('Delete Storage Profile', `Remove storage profile "${id}"? Existing videos referencing it cannot stream until reconfigured.`, async () => {
        try {
          await ctx.api.deleteStorageProfile(id);
          ctx.notify('ok', `Deleted storage profile "${id}".`);
          await refreshStorage(ctx);
        } catch (err) {
          ctx.notify('error', `Delete failed: ${err.message}`);
        }
      });
    }
  });

  el('sp-copy-cors-btn')?.addEventListener('click', async () => {
    const txt = el('sp-probe-cors-json')?.textContent || '';
    const copied = await copyText(txt);
    ctx.notify(copied ? 'ok' : 'info', copied ? 'CORS JSON copied to clipboard.' : 'Copy manually.');
  });
}

export async function refreshStorage(ctx) {
  const [status, profiles] = await Promise.all([
    ctx.api.getStorageStatus(),
    ctx.api.listStorageProfiles(),
  ]);
  ctx.state.storageStatus = status;
  ctx.state.storageProfiles = profiles || [];
  renderStorage(ctx.state.storageProfiles, status, ctx.state.whoami);
}

export function renderStorage(profiles, status, whoami) {
  const canManage = whoami?.permissions?.manage_storage !== false;
  el('sp-new-btn')?.classList.toggle('hidden', !canManage);
  el('sp-active-target').textContent = status?.active_upload_target || 'local';

  const tbody = el('sp-tbody');
  if (!tbody) return;
  if (!profiles?.length) {
    tbody.innerHTML = `<tr><td colspan="6" class="muted center-cell">No external storage profiles configured. Using local storage.</td></tr>`;
    return;
  }
  tbody.innerHTML = profiles
    .map((p) => {
      const defBadge = p.is_default_upload
        ? `<span class="badge badge-ok mono">default</span>`
        : '';
      const rawBadge = p.delete_raw_after_ready
        ? `<span class="badge badge-info mono">auto-clean raw</span>`
        : `<span class="badge badge-neutral mono">keep raw</span>`;
      const deliveryLabel = [
        p.edge_delivery ? `edge:${p.edge_delivery}` : '',
        p.upload_mode ? `up:${p.upload_mode}` : '',
        p.signed_url_ttl_secs ? `ttl:${p.signed_url_ttl_secs}s` : '',
      ]
        .filter(Boolean)
        .join(' · ');
      return `
        <tr>
          <td>
            <strong>${escapeHtml(p.id)}</strong> ${defBadge}
            <div class="muted mono">${escapeHtml(p.tenant_id || 'global')} · v${p.version}</div>
          </td>
          <td class="mono">${escapeHtml(p.provider)}</td>
          <td class="mono">${escapeHtml(p.bucket || '—')}<div class="muted">${escapeHtml(p.endpoint || p.region || '')}</div>${deliveryLabel ? `<div class="muted mono">${escapeHtml(deliveryLabel)}</div>` : ''}</td>
          <td>${rawBadge}</td>
          <td class="muted">${escapeHtml(fmtDate(p.last_verified_at))}</td>
          <td class="right-cell">
            <button type="button" class="btn btn-secondary btn-xs" data-sp-action="test" data-sp-id="${escapeHtml(p.id)}">Test</button>
            <button type="button" class="btn btn-secondary btn-xs" data-sp-action="cors" data-sp-id="${escapeHtml(p.id)}">CORS Probe</button>
            ${
              canManage
                ? `${
                    !p.is_default_upload
                      ? `<button type="button" class="btn btn-secondary btn-xs" data-sp-action="default" data-sp-id="${escapeHtml(p.id)}">Set Default</button>`
                      : ''
                  }
                  <button type="button" class="btn btn-secondary btn-xs" data-sp-action="edit" data-sp-id="${escapeHtml(p.id)}">Edit</button>
                  <button type="button" class="btn btn-danger-ghost btn-xs" data-sp-action="delete" data-sp-id="${escapeHtml(p.id)}">Delete</button>`
                : ''
            }
          </td>
        </tr>`;
    })
    .join('');
}

function openStorageForm(ctx, profile) {
  ctx.state.editingProfileId = profile ? profile.id : null;
  el('sp-form-title').textContent = profile ? `Edit Profile "${profile.id}"` : 'Add Storage Profile';
  el('sp-id').value = profile?.id || '';
  el('sp-id').readOnly = Boolean(profile);
  el('sp-provider').value = profile?.provider || 'r2';
  el('sp-bucket').value = profile?.bucket || '';
  el('sp-endpoint').value = profile?.endpoint || '';
  el('sp-region').value = profile?.region || '';
  el('sp-account-id').value = profile?.account_id || '';
  el('sp-public-url').value = profile?.public_base_url || '';
  el('sp-tenant-id').value = profile?.tenant_id || '';
  if (el('sp-upload-mode')) el('sp-upload-mode').value = profile?.upload_mode || '';
  if (el('sp-edge-delivery')) el('sp-edge-delivery').value = profile?.edge_delivery || '';
  if (el('sp-signed-ttl')) {
    el('sp-signed-ttl').value = profile?.signed_url_ttl_secs ? String(profile.signed_url_ttl_secs) : '';
  }
  el('sp-access-key').value = '';
  el('sp-secret-key').value = '';
  el('sp-delete-raw').checked = Boolean(profile?.delete_raw_after_ready ?? true);
  el('sp-is-default').checked = Boolean(profile?.is_default_upload ?? true);
  el('sp-enabled').checked = Boolean(profile?.enabled ?? true);
  el('sp-creds-hint').textContent = profile
    ? 'Leave credentials empty to preserve existing AEAD-encrypted keys.'
    : 'Credentials are verified immediately and encrypted via STREAM_MASTER_KEY.';
  updateProviderHints();
  el('sp-form-card')?.classList.remove('hidden');
}

function updateProviderHints() {
  const provider = el('sp-provider')?.value || 'r2';
  el('sp-r2-account-row')?.classList.toggle('hidden', provider !== 'r2');
}

function renderPlaybackProbe(report) {
  const card = el('sp-probe-card');
  if (!card) return;
  card.classList.remove('hidden');
  el('sp-probe-status').textContent = report.ok ? 'Playback Ready' : 'CORS Action Needed';
  el('sp-probe-status').className = `badge ${report.ok ? 'badge-ok' : 'badge-err'} mono`;
  el('sp-probe-summary').textContent = `profile=${report.profile_id} · mode=${report.delivery_mode} · OPTIONS=${report.options_status ?? '-'} · Range=${report.range_status ?? '-'} · ACAO=${report.cors_allow_origin || 'missing'}`;
  el('sp-probe-remediation').textContent = report.remediation || 'Direct browser range playback and CORS preflight passed.';
  const corsPre = el('sp-probe-cors-json');
  if (report.suggested_cors_json) {
    corsPre.textContent = JSON.stringify(report.suggested_cors_json, null, 2);
    el('sp-probe-cors-wrap')?.classList.remove('hidden');
  } else {
    el('sp-probe-cors-wrap')?.classList.add('hidden');
  }
}
