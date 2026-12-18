//! Profile preflight/reconciliation, quota compensation, batch transaction/rollback, and validation warnings.

use std::collections::{HashMap, HashSet};

use stream_core::{
    manifest::normalize_profile_delivery_options, validate_tenant_quota_id, AuthPolicyState,
    ClusterEvent, CoreError, DeploymentManifestRecord, PlatformManifestV1, PlaybackPlaneSpec,
    RuntimePolicySnapshot, StorageProfileInput, StorageProfileManifestSpec, StorageProfileRecord,
    StorageProfileRegistry, StorageProfileSettingsPatch, TenantQuotaPolicy, TenantQuotaSpec,
    TenantScope,
};

use crate::error::ApiError;
use crate::AppState;

use super::apply::{
    persist_redacted_revision, persist_runtime_policy_only, PersistedPolicyEvents,
};

pub(super) fn collect_playback_plane_warnings(
    playback: Option<&PlaybackPlaneSpec>,
    warnings: &mut Vec<String>,
) {
    let Some(pp) = playback else {
        return;
    };
    if pp.streams_rate_limit_rps.is_some() || pp.streams_rate_limit_burst.is_some() {
        warnings.push(
            "playback_plane.streams_rate_limit_* changes require restarting stream-playback processes to reconfigure rate limiters".to_string(),
        );
    }
}

pub(super) fn collect_edge_signing_config_warnings(
    state: &AppState,
    edge_signing_mode_opt: Option<&str>,
    warnings: &mut Vec<String>,
) {
    let Some(raw) = edge_signing_mode_opt
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return;
    };
    let Ok(mode) = raw.parse::<stream_core::EdgeSigningMode>() else {
        return;
    };
    let st = &state.config.storage;
    match mode {
        stream_core::EdgeSigningMode::CloudflareHmac
            if st
                .edge_hmac_secret
                .as_deref()
                .map(str::trim)
                .is_none_or(str::is_empty)
                && !state.url_signer.is_per_request_signed() =>
        {
            warnings.push(
                "edge_signing_mode='cloudflare_hmac' requires storage.edge_hmac_secret at process startup; URLs will stay unsigned until configured and restarted"
                    .to_string(),
            );
        }
        stream_core::EdgeSigningMode::CloudFrontSignedUrl
        | stream_core::EdgeSigningMode::CloudFrontPrefix
            if (st
                .cloudfront_key_pair_id
                .as_deref()
                .map(str::trim)
                .is_none_or(str::is_empty)
                || st
                    .cloudfront_private_key_pem
                    .as_deref()
                    .map(str::trim)
                    .is_none_or(str::is_empty))
                && !state.url_signer.is_per_request_signed() =>
        {
            warnings.push(format!(
                "edge_signing_mode='{}' requires cloudfront_key_pair_id and cloudfront_private_key_pem at process startup; URLs will fall back until configured and restarted",
                mode.as_str()
            ));
        }
        _ => {}
    }
}

pub(super) fn auth_spec_equivalent(
    a: &stream_core::AuthIdpAttachmentSpec,
    b: &stream_core::AuthIdpAttachmentSpec,
) -> bool {
    let norm_opt = |v: &Option<String>| {
        v.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    };
    a.mode.trim().eq_ignore_ascii_case(b.mode.trim())
        && norm_opt(&a.issuer) == norm_opt(&b.issuer)
        && norm_opt(&a.jwks_uri) == norm_opt(&b.jwks_uri)
        && norm_opt(&a.audience) == norm_opt(&b.audience)
        && a.tenant_claim
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("tenant_id")
            == b.tenant_claim
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("tenant_id")
}


fn manifest_profile_to_input(
    prof: &StorageProfileManifestSpec,
    secret: &str,
) -> StorageProfileInput {
    StorageProfileInput {
        id: prof.id.clone(),
        tenant_id: prof.tenant_id.clone(),
        provider: prof.provider.clone(),
        account_id: prof.account_id.clone(),
        endpoint: prof.endpoint.clone().unwrap_or_default(),
        bucket: prof.bucket.clone().unwrap_or_default(),
        region: prof.region.clone().unwrap_or_default(),
        access_key_id: prof.access_key_id.clone().unwrap_or_default(),
        secret_access_key: secret.to_string(),
        public_base_url: prof.public_base_url.clone(),
        upload_mode: prof.upload_mode.clone(),
        edge_delivery: prof.edge_delivery.clone(),
        signed_url_ttl_secs: prof.signed_url_ttl_secs,
        delete_raw_after_ready: prof.delete_raw_after_ready,
        is_default_upload: prof.is_default_upload,
        enabled: prof.enabled,
    }
}

fn manifest_profile_to_patch(prof: &StorageProfileManifestSpec) -> StorageProfileSettingsPatch {
    StorageProfileSettingsPatch {
        provider: Some(prof.provider.clone()),
        account_id: Some(prof.account_id.clone().unwrap_or_default()),
        endpoint: prof.endpoint.clone(),
        bucket: prof.bucket.clone(),
        region: prof.region.clone(),
        public_base_url: Some(prof.public_base_url.clone().unwrap_or_default()),
        upload_mode: Some(prof.upload_mode.clone().unwrap_or_default()),
        edge_delivery: Some(prof.edge_delivery.clone().unwrap_or_default()),
        signed_url_ttl_secs: prof.signed_url_ttl_secs,
        delete_raw_after_ready: Some(prof.delete_raw_after_ready),
        is_default_upload: Some(prof.is_default_upload),
        enabled: Some(prof.enabled),
    }
}

pub(super) async fn preflight_storage_profiles(
    state: &AppState,
    profiles: &[&StorageProfileManifestSpec],
    probe_connections: bool,
) -> Result<(), ApiError> {
    let Some(registry) = state.storage_resolver.as_profile_registry() else {
        return Ok(());
    };
    for &prof in profiles {
        let secret_opt = prof
            .secret_access_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(secret) = secret_opt {
            let input = manifest_profile_to_input(prof, secret);
            registry.preflight_profile_input(&input).await?;
            if probe_connections {
                registry.test_profile_connection(&input).await?;
            }
            continue;
        }
        if prof.id.trim().eq_ignore_ascii_case("local")
            && prof.provider.trim().eq_ignore_ascii_case("local")
        {
            continue;
        }
        let patch = manifest_profile_to_patch(prof);
        match registry.preflight_profile_patch(&prof.id, &patch).await {
            Ok(()) => {}
            Err(CoreError::NotFound(_)) => {
                return Err(ApiError(CoreError::Validation(format!(
                    "storage profile '{}' does not exist and requires secret_access_key on initial apply",
                    prof.id
                ))));
            }
            Err(err) => return Err(ApiError(err)),
        }
    }
    Ok(())
}

pub(super) async fn reconcile_tenant_quotas(
    state: &AppState,
    quotas: &[TenantQuotaSpec],
) -> Result<(), ApiError> {
    let refs: Vec<&TenantQuotaSpec> = quotas.iter().collect();
    reconcile_tenant_quotas_refs(state, &refs).await
}

pub(super) async fn reconcile_tenant_quotas_slice(
    state: &AppState,
    quotas: &[TenantQuotaSpec],
) -> Result<(), ApiError> {
    reconcile_tenant_quotas(state, quotas).await
}

async fn reconcile_tenant_quotas_refs(
    state: &AppState,
    quotas: &[&TenantQuotaSpec],
) -> Result<(), ApiError> {
    for quota in quotas {
        let policy = quota.to_policy()?;
        state.metadata.upsert_tenant_quota(&policy).await?;
    }
    Ok(())
}

async fn compensate_tenant_quotas(
    state: &AppState,
    prior_quotas: &[TenantQuotaPolicy],
    reconciled_tids: &[String],
) {
    let prior_by_tid: HashMap<&str, &TenantQuotaPolicy> = prior_quotas
        .iter()
        .map(|q| (q.tenant_id.as_str(), q))
        .collect();
    for tid in reconciled_tids {
        if let Some(prev) = prior_by_tid.get(tid.as_str()) {
            if let Err(err) = state.metadata.upsert_tenant_quota(prev).await {
                tracing::warn!(tenant_id = %tid, error = %err, "batch compensation failed restoring prior tenant quota");
            }
        } else if let Err(err) = state.metadata.delete_tenant_quota(tid).await {
            tracing::warn!(tenant_id = %tid, error = %err, "batch compensation failed deleting new tenant quota");
        }
    }
}

pub(super) struct BatchMutationPlan<'a> {
    pub(super) all_profiles: &'a [&'a StorageProfileManifestSpec],
    pub(super) prune_targets: &'a [String],
    pub(super) all_quotas: &'a [&'a TenantQuotaSpec],
    pub(super) next_policy: Option<&'a RuntimePolicySnapshot>,
    pub(super) last_deployment: Option<&'a PlatformManifestV1>,
    pub(super) actor: Option<String>,
}

pub(super) async fn execute_batch_mutations(
    state: &AppState,
    scope: &TenantScope,
    plan: BatchMutationPlan<'_>,
) -> Result<
    (
        Option<RuntimePolicySnapshot>,
        Option<DeploymentManifestRecord>,
        Option<PersistedPolicyEvents>,
    ),
    ApiError,
> {
    if !plan.all_profiles.is_empty() {
        reconcile_storage_profiles(state, plan.all_profiles).await?;
    }
    if !plan.prune_targets.is_empty() {
        if let Some(registry) = state.storage_resolver.as_profile_registry() {
            let admin_scope = TenantScope {
                tenant_id: None,
                subject: scope.subject.clone(),
                roles: vec!["admin".into()],
            };
            for target_id in plan.prune_targets {
                registry
                    .delete_profile(target_id, &admin_scope, false)
                    .await?;
            }
        }
    }

    if !plan.all_quotas.is_empty() {
        reconcile_tenant_quotas_refs(state, plan.all_quotas).await?;
    }

    let persisted_events = if let Some(policy) = plan.next_policy {
        Some(persist_runtime_policy_only(state, policy).await?)
    } else {
        None
    };

    let saved_revision = if let Some(deployment) = plan.last_deployment {
        Some(persist_redacted_revision(state, deployment, plan.actor, "active").await?)
    } else {
        None
    };

    let saved_policy = persisted_events
        .as_ref()
        .map(|events| events.saved_runtime.clone());
    Ok((saved_policy, saved_revision, persisted_events))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn compensate_batch_step4(
    state: &AppState,
    prior_profiles: &HashMap<String, StorageProfileRecord>,
    reconciled_ids: &[String],
    prune_targets: &[String],
    prior_default_target: &str,
    prior_runtime_policy: Option<&RuntimePolicySnapshot>,
    prior_auth_policy_state: Option<&AuthPolicyState>,
    prior_quotas: &[TenantQuotaPolicy],
    reconciled_quota_ids: &[String],
) {
    let mut touched: HashSet<String> = HashSet::new();
    for id in reconciled_ids.iter().chain(prune_targets.iter()) {
        if !id.eq_ignore_ascii_case("local") {
            touched.insert(id.clone());
        }
    }

    // 1. Delete newly created profiles first to free unique default-upload index slots.
    for id in &touched {
        if !prior_profiles.contains_key(id) {
            if let Err(err) = state.metadata.delete_storage_profile(id).await {
                tracing::warn!(profile_id = %id, error = %err, "batch compensation failed deleting new profile");
            }
        }
    }

    // 2. Restore modified or pruned profiles with `is_default_upload = false` first so defaults never collide.
    for id in &touched {
        if let Some(prev) = prior_profiles.get(id) {
            let mut restored = prev.clone();
            restored.is_default_upload = false;
            if let Err(err) = state.metadata.upsert_storage_profile(&restored, None).await {
                tracing::warn!(profile_id = %id, error = %err, "batch compensation failed restoring prior profile");
            }
        }
    }

    // 3. Restore ALL prior default-upload flags (including untouched profiles whose default flag was cleared).
    let mut broadcast_ids = touched.clone();
    for prev in prior_profiles.values() {
        if prev.is_default_upload {
            broadcast_ids.insert(prev.id.trim().to_ascii_lowercase());
            if let Err(err) = state
                .metadata
                .set_default_storage_profile(&prev.id, prev.tenant_id.as_deref())
                .await
            {
                tracing::warn!(profile_id = %prev.id, error = %err, "batch compensation failed restoring default profile");
            }
        }
    }

    if !prior_profiles
        .values()
        .any(|p| p.tenant_id.is_none() && p.enabled && p.is_default_upload)
    {
        let _ = state
            .storage_resolver
            .set_active_upload_target(prior_default_target)
            .await;
    }

    let _ = state.storage_resolver.sync_from_store().await;
    for id in &broadcast_ids {
        let _ = state
            .control_bus
            .publish(ClusterEvent::StorageProfileChanged {
                profile_id: id.clone(),
                version: prior_profiles.get(id).map_or(0, |p| p.version),
            })
            .await;
    }

    if !reconciled_quota_ids.is_empty() {
        compensate_tenant_quotas(state, prior_quotas, reconciled_quota_ids).await;
    }

    let fallback_default_policy;
    let target_prev_policy = match prior_runtime_policy {
        Some(prev) => prev,
        None => {
            fallback_default_policy = crate::RuntimePolicyCache::from_config(&state.config)
                .get()
                .await;
            &fallback_default_policy
        }
    };
    if let Ok(Some(current)) = state.metadata.get_runtime_policy().await {
        if current.media != target_prev_policy.media
            || current.auth != target_prev_policy.auth
            || current.dispatch != target_prev_policy.dispatch
            || current.abr_player != target_prev_policy.abr_player
            || current.retention != target_prev_policy.retention
            || current.security != target_prev_policy.security
            || current.observability != target_prev_policy.observability
            || current.edge_delivery != target_prev_policy.edge_delivery
        {
            let mut restored_input = target_prev_policy.clone();
            restored_input.version = current.version + 1;
            restored_input.updated_at = chrono::Utc::now();
            if let Ok(restored) = state.metadata.upsert_runtime_policy(&restored_input).await {
                state.runtime_policy.set(restored.clone()).await;
                state.manifest_cache.invalidate_all();
                let _ = state
                    .control_bus
                    .publish(ClusterEvent::RuntimePolicyChanged {
                        version: restored.version,
                    })
                    .await;
            }
        }
    }

    restore_auth_policy_state_if_changed(state, prior_auth_policy_state).await;
}

async fn restore_auth_policy_state_if_changed(
    state: &AppState,
    prior_auth_policy_state: Option<&AuthPolicyState>,
) {
    let Ok(Some(current_auth)) = state.metadata.get_auth_policy_state().await else {
        return;
    };
    let target_state = match prior_auth_policy_state {
        Some(prev) => {
            let changed = current_auth.mode != prev.mode
                || current_auth.allow_public_streams != prev.allow_public_streams
                || current_auth.playback_token_ttl_secs != prev.playback_token_ttl_secs
                || current_auth.jwt_issuer != prev.jwt_issuer
                || current_auth.jwt_audience != prev.jwt_audience
                || current_auth.oidc_jwks_uri != prev.oidc_jwks_uri
                || current_auth.oidc_tenant_claim != prev.oidc_tenant_claim
                || current_auth.encrypted_secrets_json != prev.encrypted_secrets_json;
            if !changed {
                return;
            }
            let mut restored = prev.clone();
            restored.version = current_auth.version + 1;
            restored.updated_at = chrono::Utc::now();
            restored
        }
        None => AuthPolicyState {
            version: current_auth.version + 1,
            mode: state.config.auth.mode.as_str().to_string(),
            allow_public_streams: state.config.auth.allow_public_streams,
            playback_token_ttl_secs: state.config.auth.playback_token_ttl_secs.max(1),
            jwt_issuer: state.config.auth.jwt_issuer.clone(),
            jwt_audience: state.config.auth.jwt_audience.clone(),
            oidc_jwks_uri: state.config.auth.oidc_jwks_uri.clone(),
            oidc_tenant_claim: state.config.auth.oidc_tenant_claim.clone(),
            encrypted_secrets_json: None,
            updated_at: chrono::Utc::now(),
        },
    };
    if let Ok(saved_auth) = state.metadata.upsert_auth_policy_state(&target_state).await {
        let _ = super::super::auth_admin::sync_dynamic_auth_if_present(state).await;
        state.manifest_cache.invalidate_all();
        let _ = state
            .control_bus
            .publish(ClusterEvent::AuthPolicyChanged {
                version: saved_auth.version,
            })
            .await;
    }
}

pub(super) async fn reconcile_manifest_profiles(
    state: &AppState,
    manifest: &PlatformManifestV1,
) -> Result<(), ApiError> {
    let profile_refs: Vec<&StorageProfileManifestSpec> =
        manifest.spec.storage_profiles.iter().collect();
    reconcile_storage_profiles(state, &profile_refs).await
}

async fn reconcile_storage_profiles(
    state: &AppState,
    profiles: &[&StorageProfileManifestSpec],
) -> Result<(), ApiError> {
    let Some(registry) = state.storage_resolver.as_profile_registry() else {
        return Ok(());
    };
    let registry_dyn: &dyn StorageProfileRegistry = registry;

    for &prof in profiles {
        let secret_opt = prof
            .secret_access_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if let Some(secret) = secret_opt {
            let input = manifest_profile_to_input(prof, secret);
            registry_dyn.upsert_profile(input, None).await?;
            continue;
        }

        if prof.id.trim().eq_ignore_ascii_case("local")
            && prof.provider.trim().eq_ignore_ascii_case("local")
        {
            if prof.is_default_upload {
                state
                    .storage_resolver
                    .set_active_upload_target("local")
                    .await?;
            }
            continue;
        }

        let patch = manifest_profile_to_patch(prof);
        match registry_dyn
            .update_profile_settings(&prof.id, patch, None)
            .await
        {
            Ok(_) => {}
            Err(CoreError::NotFound(_)) => {
                return Err(ApiError(CoreError::Validation(format!(
                    "storage profile '{}' does not exist and requires secret_access_key on initial apply",
                    prof.id
                ))));
            }
            Err(err) => return Err(ApiError(err)),
        }
    }
    if !profiles.is_empty() {
        state.manifest_cache.invalidate_all();
    }
    Ok(())
}

pub(super) const NO_EFFECTIVE_CHANGES_MSG: &str = "no effective configuration changes";

pub(super) fn storage_profile_differs(
    prof: &StorageProfileManifestSpec,
    existing_by_id: &HashMap<String, StorageProfileRecord>,
    current_default_loc: &str,
) -> bool {
    let norm_id = prof.id.trim().to_ascii_lowercase();
    if norm_id == "local" && prof.provider.trim().eq_ignore_ascii_case("local") {
        return prof.is_default_upload != current_default_loc.eq_ignore_ascii_case("local");
    }

    let Some(existing) = existing_by_id.get(&norm_id) else {
        return true;
    };
    if !existing.provider.eq_ignore_ascii_case(prof.provider.trim())
        || existing.tenant_id.as_deref()
            != prof
                .tenant_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        || existing.is_default_upload != prof.is_default_upload
        || existing.enabled != prof.enabled
    {
        return true;
    }

    let Ok(cfg) = serde_json::from_str::<serde_json::Value>(&existing.config_json) else {
        return true;
    };
    let cfg_str = |key: &str| -> &str { cfg.get(key).and_then(|v| v.as_str()).unwrap_or("") };
    let cfg_opt_str = |key: &str| -> Option<&str> {
        cfg.get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    let cfg_bool = |key: &str| -> bool { cfg.get(key).and_then(|v| v.as_bool()).unwrap_or(false) };

    if cfg_str("bucket").trim() != prof.bucket.as_deref().map(str::trim).unwrap_or("") {
        return true;
    }
    if cfg_bool("delete_raw_after_ready") != prof.delete_raw_after_ready {
        return true;
    }
    let desired_pub = prof
        .public_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/'));
    if cfg_opt_str("public_base_url").map(|s| s.trim_end_matches('/')) != desired_pub {
        return true;
    }
    if let Ok((desired_um, desired_ed, desired_ttl)) = normalize_profile_delivery_options(
        &norm_id,
        prof.upload_mode.as_deref(),
        prof.edge_delivery.as_deref(),
        prof.signed_url_ttl_secs,
    ) {
        if cfg_opt_str("upload_mode") != desired_um.as_deref() {
            return true;
        }
        if cfg_opt_str("edge_delivery") != desired_ed.as_deref() {
            return true;
        }
        let existing_ttl = cfg.get("signed_url_ttl_secs").and_then(|v| v.as_u64());
        if existing_ttl != desired_ttl {
            return true;
        }
    }
    if let Some(ep) = prof
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if cfg_str("endpoint").trim_end_matches('/') != ep.trim_end_matches('/') {
            return true;
        }
    }
    if let Some(region) = prof
        .region
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if cfg_str("region") != region {
            return true;
        }
    }
    if let Some(ak) = prof
        .access_key_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if cfg_str("access_key_id") != ak {
            return true;
        }
    }
    false
}

pub(super) fn tenant_quota_differs(
    quota: &TenantQuotaSpec,
    existing_by_tid: &HashMap<String, TenantQuotaPolicy>,
) -> bool {
    let Ok(tid) = validate_tenant_quota_id(&quota.tenant_id) else {
        return true;
    };
    let Some(existing) = existing_by_tid.get(&tid) else {
        return true;
    };
    existing.max_storage_bytes != quota.max_storage_bytes
        || existing.max_concurrent_uploads != quota.max_concurrent_uploads
        || existing.max_active_jobs != quota.max_active_jobs
        || existing.max_video_duration_secs != quota.max_video_duration_secs
        || existing.max_source_pixels != quota.max_source_pixels
}

