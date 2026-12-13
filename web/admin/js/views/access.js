import { copyText, el, escapeHtml, fmtDate, getAuthTokenKind, parseJwtClaims } from '../api.js';
import { fmtBytes } from '../components/charts.mjs';

const VALID_TENANT_RE = /^[A-Za-z0-9._:-]{1,128}$/;

function parseOptionalInt(raw, fieldName, { max = Number.MAX_SAFE_INTEGER } = {}) {
  if (raw === null || raw === undefined || String(raw).trim() === '') return null;
  const str = String(raw).trim();
  const num = Number(str);
  if (!Number.isFinite(num) || !Number.isInteger(num) || num < 0 || num > max) {
    throw new Error(`${fieldName} must be a non-negative integer (0..${max})`);
  }
  return num;
}

export function buildQuotaUpsertPayload(rawForm = {}) {
  const tenantId = String(rawForm.tenant_id || '').trim();
  if (!tenantId || tenantId.length > 128) {
    throw new Error('tenant_id must be between 1 and 128 characters (or "*" for global default).');
  }
  if (tenantId !== '*' && !VALID_TENANT_RE.test(tenantId)) {
    throw new Error('Invalid tenant_id; expected "*" or [A-Za-z0-9._:-]+.');
  }

  return {
    tenant_id: tenantId,
    body: {
      max_storage_bytes: parseOptionalInt(rawForm.max_storage_bytes, 'max_storage_bytes'),
      max_concurrent_uploads: parseOptionalInt(rawForm.max_concurrent_uploads, 'max_concurrent_uploads', {
        max: 2147483647,
      }),
      max_active_jobs: parseOptionalInt(rawForm.max_active_jobs, 'max_active_jobs', {
        max: 2147483647,
      }),
      max_video_duration_secs: parseOptionalInt(
        rawForm.max_video_duration_secs,
        'max_video_duration_secs'
      ),
      max_source_pixels: parseOptionalInt(rawForm.max_source_pixels, 'max_source_pixels'),
    },
  };
}

export function renderSessionAuthStatusHtml({
  token = '',
  whoami = null,
  authPolicy = null,
  runtimePolicy = null,
} = {}) {
  const tokenKind = getAuthTokenKind(token);
  const claims = tokenKind === 'jwt' ? parseJwtClaims(token) : null;
  const mode = whoami?.mode || authPolicy?.mode || 'disabled';
  const cookieEnabled = runtimePolicy?.abr_player?.cookie_enabled !== false;
  const directSegments = runtimePolicy?.abr_player?.direct_segment_uris !== false;
  const allowPublicStreams =
    whoami?.allow_public_streams ?? authPolicy?.allow_public_streams ?? true;

  let credLabel = 'Unauthenticated (Auth Disabled)';
  let credBadge = 'badge-neutral';
  let credDetail = 'No bearer credential attached to this browser tab.';

  if (tokenKind === 'jwt') {
    credLabel = 'Bearer JWT (OIDC / HS256)';
    credBadge = 'badge-info';
    const sub = claims?.sub ? `sub=${claims.sub}` : 'sub=—';
    const tenant = claims?.tenant_id ? `tenant=${claims.tenant_id}` : 'tenant=global';
    const expStr = Number.isFinite(Number(claims?.exp))
      ? `exp=${new Date(Number(claims.exp) * 1000).toLocaleString()}`
      : 'no exp claim';
    credDetail = `${sub} · ${tenant} · ${expStr} · stored in tab sessionStorage only`;
  } else if (tokenKind === 'api_key_or_token') {
    credLabel = 'API Key / Admin Token';
    credBadge = 'badge-ok';
    credDetail = 'Opaque credential · sent via Authorization & X-Admin-Token · tab sessionStorage only';
  }

  return `
    <div style="display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-bottom:8px;">
      <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
        <span class="badge ${credBadge} mono">${escapeHtml(credLabel)}</span>
        <span class="badge badge-neutral mono">auth mode: ${escapeHtml(mode)}</span>
        <span class="badge ${cookieEnabled ? 'badge-ok' : 'badge-warn'} mono">stream_pb cookie: ${cookieEnabled ? 'Enabled' : 'Disabled'}</span>
        <span class="badge ${allowPublicStreams ? 'badge-info' : 'badge-ok'} mono">${allowPublicStreams ? 'Public /streams/*' : 'Signed Playback Required'}</span>
        <span class="badge ${directSegments ? 'badge-info' : 'badge-neutral'} mono">${directSegments ? 'Direct Segment URIs' : '307/Proxy Gate'}</span>
      </div>
    </div>
    <div class="muted mono" style="font-size:11px;">${escapeHtml(credDetail)}</div>
  `;
}

export function renderQuotaRowsHtml(quotaViews = [], canManage = true) {
  if (!Array.isArray(quotaViews) || !quotaViews.length) {
    return `<tr><td colspan="6" class="muted center-cell">No tenant quotas configured yet. Add a global default (<code>*</code>) or per-tenant limit above.</td></tr>`;
  }

  return quotaViews
    .map((view) => {
      const tid = String(view.tenant_id || '');
      const isGlobal = tid === '*';
      const policy = view.policy || view.effective_policy || {};
      const usage = view.usage || {};
      const usedBytes = Number(usage.used_storage_bytes || 0);
      const maxBytes = policy.max_storage_bytes;
      const pct =
        maxBytes && Number(maxBytes) > 0
          ? Math.min(100, Math.round((usedBytes / Number(maxBytes)) * 100))
          : null;

      const uploadsLimit =
        policy.max_concurrent_uploads != null ? String(policy.max_concurrent_uploads) : '∞';
      const jobsLimit = policy.max_active_jobs != null ? String(policy.max_active_jobs) : '∞';
      const maxDur =
        policy.max_video_duration_secs != null ? `${policy.max_video_duration_secs}s` : '∞';
      const maxPx =
        policy.max_source_pixels != null ? Number(policy.max_source_pixels).toLocaleString() : '∞';

      const encodedTid = escapeHtml(tid);
      const policyJsonAttr = escapeHtml(JSON.stringify({ tenant_id: tid, ...policy }));

      return `
        <tr>
          <td class="mono">
            ${isGlobal ? `<span class="badge badge-info mono">* (Global Default)</span>` : `<strong>${encodedTid}</strong>`}
            ${!view.policy && view.effective_policy ? `<div class="muted" style="font-size:11px;">inherited from *</div>` : ''}
          </td>
          <td class="mono">
            <div>${escapeHtml(fmtBytes(usedBytes))} / ${maxBytes != null ? escapeHtml(fmtBytes(maxBytes)) : '∞'}</div>
            ${
              pct !== null
                ? `<div class="progress-inline" style="margin-top:4px;"><div class="progress-track"><div class="progress-fill ${pct >= 90 ? 'err' : pct >= 75 ? 'warn' : ''}" style="width:${pct}%"></div></div><span class="muted">${pct}%</span></div>`
                : ''
            }
          </td>
          <td class="mono">${Number(usage.active_uploads || 0)} / ${escapeHtml(uploadsLimit)}</td>
          <td class="mono">${Number(usage.active_jobs || 0)} / ${escapeHtml(jobsLimit)}</td>
          <td class="mono">${escapeHtml(maxDur)} · ${escapeHtml(maxPx)} px</td>
          <td class="right-cell">
            ${
              canManage
                ? `<button type="button" class="btn btn-secondary btn-xs" data-edit-quota="${policyJsonAttr}">Edit</button>
                   ${view.policy ? `<button type="button" class="btn btn-danger-ghost btn-xs" data-delete-quota="${encodedTid}">Delete</button>` : ''}`
                : `<span class="muted">read-only</span>`
            }
          </td>
        </tr>`;
    })
    .join('');
}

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
      renderAuthPolicy(updated, ctx.state.whoami, ctx.state);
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

  // Per-tenant quota bindings
  el('acl-quota-refresh-btn')?.addEventListener('click', () => refreshQuotasOnly(ctx));
  el('acl-quota-use-global-btn')?.addEventListener('click', () => {
    if (el('acl-quota-tenant-id')) el('acl-quota-tenant-id').value = '*';
  });
  el('acl-quota-clear-btn')?.addEventListener('click', () => populateQuotaForm({}));

  el('acl-quota-lookup-btn')?.addEventListener('click', async () => {
    const tid = (el('acl-quota-lookup-input')?.value || '').trim();
    const out = el('acl-quota-lookup-result');
    if (!tid) {
      ctx.notify('error', 'Enter a tenant_id (or *) to inspect effective quota & usage.');
      return;
    }
    try {
      const view = await ctx.api.getQuota(tid);
      if (out) {
        out.classList.remove('hidden');
        const eff = view.effective_policy;
        const usage = view.usage || {};
        out.innerHTML = `
          <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
            <span class="mono"><strong>${escapeHtml(view.tenant_id)}</strong> · ${view.policy ? 'Custom policy' : eff ? 'Inherits * global default' : 'Unlimited (no quota set)'}</span>
            <span class="mono muted">Used: ${escapeHtml(fmtBytes(usage.used_storage_bytes || 0))} · Uploads: ${Number(usage.active_uploads || 0)} · Jobs: ${Number(usage.active_jobs || 0)}</span>
          </div>`;
      }
    } catch (err) {
      if (out) {
        out.classList.remove('hidden');
        out.innerHTML = `<span class="text-danger mono">${escapeHtml(err.message)}</span>`;
      }
    }
  });

  el('acl-quota-form')?.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    let parsed;
    try {
      parsed = buildQuotaUpsertPayload({
        tenant_id: el('acl-quota-tenant-id')?.value,
        max_storage_bytes: el('acl-quota-max-storage')?.value,
        max_concurrent_uploads: el('acl-quota-max-uploads')?.value,
        max_active_jobs: el('acl-quota-max-jobs')?.value,
        max_video_duration_secs: el('acl-quota-max-duration')?.value,
        max_source_pixels: el('acl-quota-max-pixels')?.value,
      });
    } catch (validationErr) {
      ctx.notify('error', validationErr.message);
      return;
    }

    try {
      await ctx.api.upsertQuota(parsed.tenant_id, parsed.body);
      ctx.notify('ok', `Tenant quota saved for "${parsed.tenant_id}".`);
      await refreshQuotasOnly(ctx);
    } catch (err) {
      ctx.notify('error', `Failed saving quota: ${err.message}`);
    }
  });

  el('acl-quotas-tbody')?.addEventListener('click', (ev) => {
    const editBtn = ev.target.closest('button[data-edit-quota]');
    if (editBtn) {
      try {
        const policy = JSON.parse(editBtn.getAttribute('data-edit-quota') || '{}');
        populateQuotaForm(policy);
        el('acl-quota-tenant-id')?.focus();
      } catch {
        // Ignore malformed edit payload.
      }
      return;
    }

    const delBtn = ev.target.closest('button[data-delete-quota]');
    if (!delBtn) return;
    const tid = delBtn.getAttribute('data-delete-quota');
    ctx.confirm(
      'Delete Tenant Quota',
      `Remove custom quota override for "${tid}"?${tid === '*' ? ' Tenants without custom limits will become unlimited.' : ' This tenant will fall back to the "*" global default if configured.'}`,
      async () => {
        try {
          await ctx.api.deleteQuota(tid);
          ctx.notify('ok', `Quota override deleted for "${tid}".`);
          await refreshQuotasOnly(ctx);
        } catch (err) {
          ctx.notify('error', `Delete quota failed: ${err.message}`);
        }
      }
    );
  });
}

function populateQuotaForm(policy = {}) {
  if (el('acl-quota-tenant-id')) el('acl-quota-tenant-id').value = policy.tenant_id || '';
  if (el('acl-quota-max-storage')) {
    el('acl-quota-max-storage').value =
      policy.max_storage_bytes != null ? String(policy.max_storage_bytes) : '';
  }
  if (el('acl-quota-max-uploads')) {
    el('acl-quota-max-uploads').value =
      policy.max_concurrent_uploads != null ? String(policy.max_concurrent_uploads) : '';
  }
  if (el('acl-quota-max-jobs')) {
    el('acl-quota-max-jobs').value =
      policy.max_active_jobs != null ? String(policy.max_active_jobs) : '';
  }
  if (el('acl-quota-max-duration')) {
    el('acl-quota-max-duration').value =
      policy.max_video_duration_secs != null ? String(policy.max_video_duration_secs) : '';
  }
  if (el('acl-quota-max-pixels')) {
    el('acl-quota-max-pixels').value =
      policy.max_source_pixels != null ? String(policy.max_source_pixels) : '';
  }
}

async function refreshQuotasOnly(ctx) {
  const tbody = el('acl-quotas-tbody');
  if (!tbody) return;
  const canManage = ctx.state.whoami?.permissions?.manage_security !== false;
  try {
    const quotas = await ctx.api.listQuotas();
    ctx.state.tenantQuotas = Array.isArray(quotas) ? quotas : [];
    tbody.innerHTML = renderQuotaRowsHtml(ctx.state.tenantQuotas, canManage);
  } catch (err) {
    tbody.innerHTML = `<tr><td colspan="6" class="muted center-cell">${escapeHtml(err.message || 'Quotas unavailable')}</td></tr>`;
  }
}

export async function refreshAccessData(ctx) {
  const canManage = ctx.state.whoami?.permissions?.manage_security !== false;
  const sessionBox = el('acl-session-auth-status');

  const tasks = [
    canManage ? ctx.api.getAuthPolicy() : Promise.resolve(null),
    canManage ? ctx.api.listApiKeys() : Promise.resolve({ keys: [] }),
    ctx.api.listQuotas(),
    ctx.state.runtimePolicy ? Promise.resolve(ctx.state.runtimePolicy) : ctx.api.getRuntimePolicy(),
  ];

  const [policyRes, keysRes, quotasRes, runtimeRes] = await Promise.allSettled(tasks);

  if (runtimeRes.status === 'fulfilled' && runtimeRes.value) {
    ctx.state.runtimePolicy = runtimeRes.value;
  }
  if (policyRes.status === 'fulfilled' && policyRes.value) {
    ctx.state.authPolicy = policyRes.value;
  }
  if (keysRes.status === 'fulfilled' && keysRes.value) {
    ctx.state.apiKeys = keysRes.value?.keys || [];
  }

  if (sessionBox) {
    sessionBox.innerHTML = renderSessionAuthStatusHtml({
      token: ctx.state.token,
      whoami: ctx.state.whoami,
      authPolicy: ctx.state.authPolicy,
      runtimePolicy: ctx.state.runtimePolicy,
    });
  }

  renderAuthPolicy(canManage ? ctx.state.authPolicy : null, ctx.state.whoami);
  renderApiKeys(canManage ? ctx.state.apiKeys : [], ctx.state.whoami);

  const quotasTbody = el('acl-quotas-tbody');
  if (quotasTbody) {
    if (quotasRes.status === 'fulfilled') {
      ctx.state.tenantQuotas = Array.isArray(quotasRes.value) ? quotasRes.value : [];
      quotasTbody.innerHTML = renderQuotaRowsHtml(ctx.state.tenantQuotas, canManage);
    } else {
      quotasTbody.innerHTML = `<tr><td colspan="6" class="muted center-cell">${escapeHtml(quotasRes.reason?.message || 'Quotas unavailable')}</td></tr>`;
    }
  }
  el('acl-quota-form')?.classList.toggle('hidden', !canManage);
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
  const modeVal = String(policy.mode || 'disabled');
  const escapedMode = typeof CSS !== 'undefined' && typeof CSS.escape === 'function'
    ? CSS.escape(modeVal)
    : modeVal.replace(/[^a-zA-Z0-9_-]/g, '');
  const modeInput = document.querySelector(`input[name="acl-mode"][value="${escapedMode}"]`);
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
