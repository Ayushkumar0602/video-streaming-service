import { copyText, el, escapeHtml, fmtDate } from '../api.js';

export function bindAccessView(ctx) {
  const modeInputs = document.querySelectorAll('input[name="acl-mode"]');
  modeInputs.forEach((input) => {
    input.addEventListener('change', () => updateAuthFieldVisibility());
  });

  el('acl-save-policy-btn')?.addEventListener('click', async () => {
    const mode = document.querySelector('input[name="acl-mode"]:checked')?.value || 'disabled';
    const ttlRaw = Number(el('acl-playback-ttl').value || 3600);
    const payload = {
      mode,
      allow_public_streams: Boolean(el('acl-allow-public-streams').checked),
      playback_token_ttl_secs: Number.isFinite(ttlRaw) && ttlRaw > 0 ? ttlRaw : 3600,
      jwt_issuer: el('acl-jwt-issuer').value.trim() || null,
      jwt_audience: el('acl-jwt-audience').value.trim() || null,
      oidc_jwks_uri: el('acl-oidc-jwks').value.trim() || null,
      oidc_tenant_claim: el('acl-oidc-tenant-claim').value.trim() || 'tenant_id',
      jwt_hs256_secret: el('acl-jwt-secret').value.trim() || null,
      playback_signing_secret: el('acl-playback-secret').value.trim() || null,
    };
    try {
      const updated = await ctx.api.updateAuthPolicy(payload);
      el('acl-jwt-secret').value = '';
      el('acl-playback-secret').value = '';
      ctx.state.authPolicy = updated;
      renderAuthPolicy(updated, ctx.state.whoami);
      ctx.notify('ok', `Access-control policy saved and hot-reloaded (v${updated.version}, mode=${updated.mode}).`);
      await ctx.refreshWhoami();
    } catch (err) {
      ctx.notify('error', `Failed to update access policy: ${err.message}`);
    }
  });

  el('acl-open-key-modal-btn')?.addEventListener('click', () => {
    el('key-modal-name').value = '';
    el('key-modal-tenant').value = '';
    el('key-modal-ttl').value = '';
    document.querySelectorAll('input[name="key-modal-role"]').forEach((cb) => {
      cb.checked = cb.value === 'uploader';
    });
    el('create-key-modal').classList.remove('hidden');
  });

  el('key-modal-cancel-btn')?.addEventListener('click', () => {
    el('create-key-modal').classList.add('hidden');
  });

  el('create-key-form')?.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const name = el('key-modal-name').value.trim();
    const roles = Array.from(document.querySelectorAll('input[name="key-modal-role"]:checked')).map(
      (c) => c.value
    );
    const tenant_id = el('key-modal-tenant').value.trim() || null;
    const ttlNum = Number(el('key-modal-ttl').value || 0);
    const ttl_days = Number.isFinite(ttlNum) && ttlNum > 0 ? Math.floor(ttlNum) : null;

    if (!name) {
      ctx.notify('error', 'Key name is required.');
      return;
    }
    if (!roles.length) {
      ctx.notify('error', 'Select at least one RBAC role.');
      return;
    }
    try {
      const created = await ctx.api.createApiKey({ name, roles, tenant_id, ttl_days });
      el('create-key-modal').classList.add('hidden');
      el('reveal-key-secret').textContent = created.key;
      el('reveal-key-meta').textContent = `Key "${created.api_key.name}" (${created.api_key.roles.join(', ')}) — Copy now; this secret cannot be viewed again.`;
      el('reveal-key-modal').classList.remove('hidden');
      await refreshAccessData(ctx);
    } catch (err) {
      ctx.notify('error', `Failed to create API key: ${err.message}`);
    }
  });

  el('reveal-key-copy-btn')?.addEventListener('click', async () => {
    const sec = el('reveal-key-secret').textContent || '';
    const copied = await copyText(sec);
    ctx.notify(copied ? 'ok' : 'info', copied ? 'API key copied to clipboard.' : 'Copy manually from box.');
  });

  el('reveal-key-close-btn')?.addEventListener('click', () => {
    el('reveal-key-secret').textContent = '';
    el('reveal-key-modal').classList.add('hidden');
  });

  el('acl-keys-tbody')?.addEventListener('click', async (ev) => {
    const btn = ev.target.closest('button[data-revoke-key]');
    if (!btn) return;
    const keyId = btn.getAttribute('data-revoke-key');
    const keyName = btn.getAttribute('data-key-name') || keyId;
    ctx.confirm(
      'Revoke API Key',
      `Immediately revoke "${keyName}" (${keyId})? Any client or CI pipeline using it will receive 401 Unauthorized immediately.`,
      async () => {
        try {
          await ctx.api.revokeApiKey(keyId);
          ctx.notify('ok', `API key "${keyName}" revoked.`);
          await refreshAccessData(ctx);
        } catch (err) {
          ctx.notify('error', `Revoke failed: ${err.message}`);
        }
      }
    );
  });
}

export async function refreshAccessData(ctx) {
  const canManage = ctx.state.whoami?.permissions?.manage_security !== false;
  if (!canManage) {
    renderAuthPolicy(null, ctx.state.whoami);
    renderApiKeys([], ctx.state.whoami);
    return;
  }
  const [policy, keysResp] = await Promise.all([
    ctx.api.getAuthPolicy(),
    ctx.api.listApiKeys(),
  ]);
  ctx.state.authPolicy = policy;
  ctx.state.apiKeys = keysResp?.keys || [];
  renderAuthPolicy(policy, ctx.state.whoami);
  renderApiKeys(ctx.state.apiKeys, ctx.state.whoami);
}

export function renderAuthPolicy(policy, whoami) {
  const canManage = whoami?.permissions?.manage_security !== false;
  el('acl-readonly-notice')?.classList.toggle('hidden', canManage);

  if (whoami) {
    el('acl-whoami-principal').textContent = whoami.principal || '—';
    el('acl-whoami-roles').textContent = (whoami.roles || []).join(', ') || 'none';
    el('acl-whoami-tenant').textContent = whoami.tenant_id || 'global';
    el('acl-admin-isolation-badge').textContent = whoami.public_expose_admin
      ? 'Exposed on Public Port'
      : 'Isolated (:9090 only)';
    el('acl-admin-isolation-badge').className = `badge ${
      whoami.public_expose_admin ? 'badge-warn' : 'badge-ok'
    } mono`;
  }

  if (!policy) return;
  el('acl-policy-version').textContent = `v${policy.version}`;
  const modeInput = document.querySelector(`input[name="acl-mode"][value="${policy.mode}"]`);
  if (modeInput) modeInput.checked = true;

  el('acl-allow-public-streams').checked = Boolean(policy.allow_public_streams);
  el('acl-playback-ttl').value = String(policy.playback_token_ttl_secs || 3600);
  el('acl-jwt-issuer').value = policy.jwt_issuer || '';
  el('acl-jwt-audience').value = policy.jwt_audience || '';
  el('acl-oidc-jwks').value = policy.oidc_jwks_uri || '';
  el('acl-oidc-tenant-claim').value = policy.oidc_tenant_claim || 'tenant_id';

  el('acl-jwt-secret-badge').textContent = policy.has_jwt_hs256_secret ? 'Secret configured' : 'Not set';
  el('acl-jwt-secret-badge').className = `badge ${policy.has_jwt_hs256_secret ? 'badge-ok' : 'badge-neutral'} mono`;

  el('acl-playback-secret-badge').textContent = policy.has_playback_signing_secret
    ? 'Signing secret configured'
    : 'Not set';
  el('acl-playback-secret-badge').className = `badge ${
    policy.has_playback_signing_secret ? 'badge-ok' : 'badge-warn'
  } mono`;

  updateAuthFieldVisibility();
}

export function renderApiKeys(keys, whoami) {
  const canManage = whoami?.permissions?.manage_security !== false;
  const tbody = el('acl-keys-tbody');
  if (!tbody) return;
  if (!canManage) {
    tbody.innerHTML = `<tr><td colspan="7" class="muted center-cell">Admin role required to inspect or manage API keys.</td></tr>`;
    return;
  }
  if (!keys.length) {
    tbody.innerHTML = `<tr><td colspan="7" class="muted center-cell">No dynamic API keys created yet. Click "+ Create API Key" above.</td></tr>`;
    return;
  }
  tbody.innerHTML = keys
    .map((k) => {
      const statusBadge = k.active
        ? `<span class="badge badge-ok mono">active</span>`
        : k.revoked_at
        ? `<span class="badge badge-err mono">revoked</span>`
        : `<span class="badge badge-warn mono">expired</span>`;
      const rolesHtml = (k.roles || [])
        .map((r) => `<span class="badge badge-info mono">${escapeHtml(r)}</span>`)
        .join(' ');
      return `
        <tr>
          <td><strong>${escapeHtml(k.name)}</strong><div class="muted mono">${escapeHtml(k.id.slice(0, 12))}…</div></td>
          <td class="mono">${escapeHtml(k.key_prefix)}…</td>
          <td>${rolesHtml}</td>
          <td class="mono">${escapeHtml(k.tenant_id || 'global')}</td>
          <td class="muted">${escapeHtml(fmtDate(k.last_used_at))}</td>
          <td>${statusBadge}</td>
          <td class="right-cell">
            ${
              k.active
                ? `<button type="button" class="btn btn-danger-ghost btn-xs" data-revoke-key="${escapeHtml(
                    k.id
                  )}" data-key-name="${escapeHtml(k.name)}">Revoke</button>`
                : `<span class="muted">—</span>`
            }
          </td>
        </tr>`;
    })
    .join('');
}

function updateAuthFieldVisibility() {
  const mode = document.querySelector('input[name="acl-mode"]:checked')?.value || 'disabled';
  el('acl-jwt-panel')?.classList.toggle('hidden', mode !== 'jwt' && mode !== 'oidc');
  el('acl-jwt-secret-row')?.classList.toggle('hidden', mode !== 'jwt');
  el('acl-oidc-jwks-row')?.classList.toggle('hidden', mode !== 'oidc');
}
