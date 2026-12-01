import { copyText, el, escapeHtml, fmtDate } from '../api.js';

export function bindManifestsView(ctx) {
  el('mf-reload-btn')?.addEventListener('click', () => refreshManifestsAndAudit(ctx));
  el('mf-dryrun-btn')?.addEventListener('click', () => submitYamlManifest(ctx, true));
  el('mf-apply-btn')?.addEventListener('click', () => submitYamlManifest(ctx, false));

  el('mf-revisions-tbody')?.addEventListener('click', (ev) => {
    const btn = ev.target.closest('button[data-rollback-ver]');
    if (!btn) return;
    const ver = btn.getAttribute('data-rollback-ver');
    ctx.confirm('Rollback Platform Manifest', `Roll back cluster state to immutable revision v${ver}?`, async () => {
      try {
        await ctx.api.rollbackManifest(ver);
        ctx.notify('ok', `Rolled back to revision v${ver}.`);
        await refreshManifestsAndAudit(ctx);
      } catch (err) {
        ctx.notify('error', `Rollback failed: ${err.message}`);
      }
    });
  });

  el('bp-generate-btn')?.addEventListener('click', () => generateBlueprint(ctx));
  el('bp-copy-btn')?.addEventListener('click', async () => {
    const ok = await copyText(el('bp-output')?.textContent || '');
    ctx.notify(ok ? 'ok' : 'info', ok ? 'Blueprint copied.' : 'Copy manually.');
  });
}

export async function refreshManifestsAndAudit(ctx) {
  const canManifest = ctx.state.whoami?.permissions?.manage_manifests !== false;
  const tasks = [ctx.api.listAuditEvents(80)];
  if (canManifest) {
    tasks.push(ctx.api.getManifestYaml(), ctx.api.listRevisions());
  }
  const results = await Promise.allSettled(tasks);
  if (results[0].status === 'fulfilled') {
    renderAudit(results[0].value || []);
  }
  if (canManifest && results[1]?.status === 'fulfilled') {
    el('mf-yaml-editor').value = results[1].value || '';
  }
  if (canManifest && results[2]?.status === 'fulfilled') {
    renderRevisions(results[2].value || [], ctx.state.whoami);
  }
}

async function submitYamlManifest(ctx, dryRun) {
  const yaml = el('mf-yaml-editor').value;
  if (!yaml.trim()) {
    ctx.notify('error', 'Manifest YAML cannot be empty.');
    return;
  }
  try {
    const res = await ctx.api.batchManifests(yaml, `dry_run=${dryRun ? 'true' : 'false'}`);
    el('mf-diff-output').textContent = (res.diff_summary || ['No diff']).join('\n');
    if (!dryRun) {
      ctx.notify('ok', `Manifest applied cleanly (${res.applied_resources} resource(s)).`);
      await refreshManifestsAndAudit(ctx);
    } else {
      ctx.notify('info', 'Manifest dry-run validated.');
    }
  } catch (err) {
    ctx.notify('error', `Manifest error: ${err.message}`);
  }
}

function renderRevisions(revs, whoami) {
  const tbody = el('mf-revisions-tbody');
  if (!tbody) return;
  const canManage = whoami?.permissions?.manage_manifests !== false;
  if (!revs.length) {
    tbody.innerHTML = `<tr><td colspan="5" class="muted center-cell">No manifest revisions stored yet.</td></tr>`;
    return;
  }
  tbody.innerHTML = revs
    .map(
      (r) => `
      <tr>
        <td class="mono">v${r.version}</td>
        <td><span class="badge badge-${r.status === 'active' ? 'ok' : 'neutral'} mono">${escapeHtml(r.status)}</span></td>
        <td class="mono">${escapeHtml(r.applied_by || 'system')}</td>
        <td class="muted">${escapeHtml(fmtDate(r.applied_at))}</td>
        <td class="right-cell">
          ${
            canManage && r.status !== 'active'
              ? `<button type="button" class="btn btn-secondary btn-xs" data-rollback-ver="${r.version}">Rollback</button>`
              : `<span class="muted">—</span>`
          }
        </td>
      </tr>`
    )
    .join('');
}

function renderAudit(events) {
  const tbody = el('audit-tbody');
  if (!tbody) return;
  if (!events.length) {
    tbody.innerHTML = `<tr><td colspan="5" class="muted center-cell">No audit events recorded yet.</td></tr>`;
    return;
  }
  tbody.innerHTML = events
    .map(
      (e) => `
      <tr>
        <td class="muted">${escapeHtml(fmtDate(e.occurred_at))}</td>
        <td class="mono">${escapeHtml(e.actor_subject || '-')} <span class="badge badge-neutral mono">${escapeHtml(e.actor_role)}</span></td>
        <td class="mono">${escapeHtml(e.action)}</td>
        <td class="mono">${escapeHtml(e.target_type)}${e.target_id ? `:${escapeHtml(e.target_id)}` : ''}</td>
        <td><span class="badge badge-${e.outcome === 'ok' || e.outcome === 'success' ? 'ok' : 'err'} mono">${escapeHtml(e.outcome)}</span></td>
      </tr>`
    )
    .join('');
}

async function generateBlueprint(ctx) {
  const target = el('bp-target').value;
  const q = new URLSearchParams();
  const db = el('bp-db').value;
  const topo = el('bp-topology').value;
  if (db) q.set('db', db);
  if (topo) q.set('topology', topo);
  try {
    const bp = await ctx.api.getBlueprint(target, q.toString());
    el('bp-output').textContent = bp.content || JSON.stringify(bp, null, 2);
    el('bp-cli-cmd').textContent = `streamctl blueprint ${target} --db ${db} --topology ${topo}`;
    ctx.notify('ok', `Generated zero-secret "${target}" blueprint.`);
  } catch (err) {
    ctx.notify('error', `Blueprint generation failed: ${err.message}`);
  }
}
