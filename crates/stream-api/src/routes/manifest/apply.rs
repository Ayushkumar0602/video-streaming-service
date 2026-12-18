//! Declarative manifest dry-run, single apply, atomic batch apply, and rollback routes.

use std::collections::{HashMap, HashSet};

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::HeaderMap;
use axum::{Extension, Json};
use stream_core::{
    parse_manifest_stream, validate_manifest_stream_with_options, validate_storage_profiles,
    validate_tenant_quota_id, validate_tenant_quotas_batch, ClusterEvent, CoreError,
    DeploymentManifestRecord, MaintenanceLockGuard, ManifestDryRunReport, ManifestResource,
    PlatformManifestV1, RuntimePolicySnapshot, StorageProfileManifestSpec, StorageProfileRecord,
    TenantQuotaPolicy, TenantQuotaSpec, TenantScope, MANIFEST_API_VERSION,
};

use crate::error::ApiError;
use crate::state::{
    authorize_admin_or_request, record_control_audit_event, require_admin_access, AuditRecordInput,
};
use crate::AppState;

use super::export::{
    build_effective_redacted_manifest, compute_batch_diff_items, compute_manifest_diff,
    detect_restart_required_fields, load_effective_runtime_policy, policy_from_deployment_manifest,
};
use super::reconcile::{
    auth_spec_equivalent, collect_edge_signing_config_warnings, collect_playback_plane_warnings,
    compensate_batch_step4, execute_batch_mutations, preflight_storage_profiles,
    reconcile_manifest_profiles, reconcile_tenant_quotas, reconcile_tenant_quotas_slice,
    storage_profile_differs, tenant_quota_differs, BatchMutationPlan, NO_EFFECTIVE_CHANGES_MSG,
};
use super::{
    ManifestApplyResponse, ManifestBatchQuery, ManifestBatchResponse, ManifestInputBody,
    ManifestRevisionSummary, MANIFEST_APPLY_LOCK_KEY,
};

pub async fn dry_run_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    body: String,
) -> Result<Json<ManifestDryRunReport>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "dry-run platform manifest")?;

    let current = build_effective_redacted_manifest(&state).await?;
    let parsed = match parse_manifest_payload(&body) {
        Ok(m) => m,
        Err(ApiError(err)) => {
            return Ok(Json(ManifestDryRunReport {
                valid: false,
                checksum_sha256: String::new(),
                errors: vec![err.to_string()],
                warnings: Vec::new(),
                redacted_yaml: String::new(),
                diff_summary: Vec::new(),
            }));
        }
    };

    let allow_priv_storage = state.config.effective_allow_private_storage_endpoints();
    let allow_priv_webhooks = state.config.webhooks.allow_private_urls;
    let custom_profiles: Vec<String> = state
        .config
        .transcoder
        .custom_profiles
        .keys()
        .cloned()
        .collect();
    let mut warnings = Vec::new();
    let mut errors = Vec::new();
    match parsed.validate_with_options(allow_priv_storage, allow_priv_webhooks, &custom_profiles) {
        Ok(mut w) => warnings.append(&mut w),
        Err(err) => errors.push(err.to_string()),
    }
    collect_edge_signing_config_warnings(
        &state,
        parsed.spec.edge_delivery.edge_signing_mode.as_deref(),
        &mut warnings,
    );
    collect_playback_plane_warnings(parsed.spec.playback_plane.as_ref(), &mut warnings);
    if parsed.spec.compute.topology != state.config.server.mode.as_str()
        && parsed.spec.compute.topology != "embedded"
    {
        warnings.push(format!(
            "compute.topology change ('{}' -> '{}') applies on next pod rollout",
            state.config.server.mode.as_str(),
            parsed.spec.compute.topology
        ));
    }

    let redacted = parsed.redacted();
    let redacted_yaml = redacted.to_yaml()?;
    let checksum_sha256 = redacted.canonical_sha256()?;
    let diff_summary = compute_manifest_diff(&current, &redacted);

    Ok(Json(ManifestDryRunReport {
        valid: errors.is_empty(),
        checksum_sha256,
        errors,
        warnings,
        redacted_yaml,
        diff_summary,
    }))
}

/// `POST /v1/admin/manifest/apply` validates, reconciles profiles, persists a new revision, and audits.
pub async fn apply_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    body: String,
) -> Result<Json<ManifestApplyResponse>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "apply platform manifest")?;

    with_manifest_mutation_lock(&state, true, || async {
        let current = build_effective_redacted_manifest(&state).await?;
        let parsed = parse_manifest_payload(&body)?;
        let custom_profiles: Vec<String> = state
            .config
            .transcoder
            .custom_profiles
            .keys()
            .cloned()
            .collect();
        let warnings = parsed.validate_with_options(
            state.config.effective_allow_private_storage_endpoints(),
            state.config.webhooks.allow_private_urls,
            &custom_profiles,
        )?;
        let profile_refs: Vec<&StorageProfileManifestSpec> =
            parsed.spec.storage_profiles.iter().collect();
        preflight_storage_profiles(&state, &profile_refs, true).await?;

        let prior_profiles: HashMap<String, StorageProfileRecord> = state
            .metadata
            .list_storage_profiles()
            .await?
            .into_iter()
            .map(|rec| (rec.id.trim().to_ascii_lowercase(), rec))
            .collect();
        let prior_default_target = state.storage_resolver.default_upload_location();
        let prior_runtime_policy = state.metadata.get_runtime_policy().await?;
        let prior_auth_policy_state = state.metadata.get_auth_policy_state().await?;
        let prior_quotas = state.metadata.list_tenant_quotas().await?;
        let reconciled_ids: Vec<String> = parsed
            .spec
            .storage_profiles
            .iter()
            .map(|p| p.id.trim().to_ascii_lowercase())
            .collect();
        let reconciled_quota_ids: Vec<String> = parsed
            .spec
            .quotas
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .filter_map(|q| validate_tenant_quota_id(&q.tenant_id).ok())
            .collect();

        let current_policy = load_effective_runtime_policy(&state).await?;
        let next_policy = policy_from_deployment_manifest(&current_policy, &parsed);
        let actor = scope
            .subject
            .clone()
            .or_else(|| scope.tenant_id.clone())
            .or_else(|| Some("admin".to_string()));
        let restart_required_fields = detect_restart_required_fields(&state, Some(&parsed), None);

        let apply_res: Result<(DeploymentManifestRecord, PersistedPolicyEvents), ApiError> =
            async {
                reconcile_manifest_profiles(&state, &parsed).await?;
                if let Some(ref quotas) = parsed.spec.quotas {
                    reconcile_tenant_quotas(&state, quotas).await?;
                }
                let persisted_policy = persist_runtime_policy_only(&state, &next_policy).await?;
                let saved = persist_redacted_revision(&state, &parsed, actor, "active").await?;
                Ok((saved, persisted_policy))
            }
            .await;

        let (saved, persisted_policy) = match apply_res {
            Ok(res) => res,
            Err(err) => {
                compensate_batch_step4(
                    &state,
                    &prior_profiles,
                    &reconciled_ids,
                    &[],
                    &prior_default_target,
                    prior_runtime_policy.as_ref(),
                    prior_auth_policy_state.as_ref(),
                    &prior_quotas,
                    &reconciled_quota_ids,
                )
                .await;
                return Err(err);
            }
        };
        broadcast_persisted_policy_events(&state, &persisted_policy).await;
        let redacted = parsed.redacted();
        let redacted_yaml = saved.manifest_yaml.clone();
        let diff_summary = compute_manifest_diff(&current, &redacted);
        let version_str = saved.version.to_string();

        record_control_audit_event(
            &state,
            &headers,
            &scope,
            AuditRecordInput {
                action: "manifest.apply",
                target_type: "deployment_manifest",
                target_id: Some(&version_str),
                outcome: "ok",
                metadata: serde_json::json!({
                    "version": saved.version,
                    "checksum_sha256": saved.checksum_sha256,
                    "warnings": warnings,
                    "restart_required_fields": restart_required_fields,
                }),
            },
        )
        .await;

        Ok(Json(ManifestApplyResponse {
            revision: saved.into(),
            manifest: redacted,
            redacted_yaml,
            diff_summary,
            restart_required: !restart_required_fields.is_empty(),
            restart_required_fields,
        }))
    })
    .await
}

/// `POST /v1/admin/manifests/batch` atomically pre-validates and applies a multi-resource manifest stream.
pub async fn batch_manifests(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ManifestBatchQuery>,
    body: String,
) -> Result<Json<ManifestBatchResponse>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "apply platform manifest batch")?;

    // 1. Preflight-parse and validate ALL documents before any DB or resolver mutation.
    let resources = parse_manifest_stream(&body)?;
    let custom_profiles: Vec<String> = state
        .config
        .transcoder
        .custom_profiles
        .keys()
        .cloned()
        .collect();
    let mut warnings = validate_manifest_stream_with_options(
        &resources,
        state.config.effective_allow_private_storage_endpoints(),
        state.config.webhooks.allow_private_urls,
        &custom_profiles,
    )?;

    let mut all_profiles: Vec<&StorageProfileManifestSpec> = Vec::new();
    let mut all_quotas: Vec<&TenantQuotaSpec> = Vec::new();
    let mut has_storage_declarations = false;
    for resource in &resources {
        match resource {
            ManifestResource::Deployment(m) => {
                has_storage_declarations = true;
                all_profiles.extend(m.spec.storage_profiles.iter());
                if let Some(ref quotas) = m.spec.quotas {
                    all_quotas.extend(quotas.iter());
                }
            }
            ManifestResource::StorageProfile(sp) => {
                has_storage_declarations = true;
                all_profiles.push(&sp.spec);
            }
            ManifestResource::TenantQuota(tq) => {
                all_quotas.push(&tq.spec);
            }
            ManifestResource::RuntimePolicy(_) | ManifestResource::DispatchPolicy(_) => {}
        }
    }
    if !all_quotas.is_empty() {
        validate_tenant_quotas_batch(all_quotas.iter().copied())?;
    }
    if !all_profiles.is_empty() {
        warnings.extend(validate_storage_profiles(
            &all_profiles,
            state.config.effective_allow_private_storage_endpoints(),
        )?);
        preflight_storage_profiles(&state, &all_profiles, !query.dry_run).await?;
    }

    let submitted_ids: HashSet<String> = all_profiles
        .iter()
        .map(|p| p.id.trim().to_ascii_lowercase())
        .collect();

    with_manifest_mutation_lock(&state, !query.dry_run, || async {
        if let Some(expected_rev) = query.expected_revision {
            let active_rev = state
                .metadata
                .get_active_deployment_manifest()
                .await?
                .map_or(0, |rec| rec.version);
            if active_rev != expected_rev {
                return Err(ApiError(CoreError::Conflict(format!(
                    "manifest revision mismatch: expected revision {expected_rev}, active revision is {active_rev}"
                ))));
            }
        }

        let existing_profiles = state.metadata.list_storage_profiles().await?;
    let existing_by_id: HashMap<String, StorageProfileRecord> = existing_profiles
        .iter()
        .map(|rec| (rec.id.trim().to_ascii_lowercase(), rec.clone()))
        .collect();

    // 2. Preflight-check prune candidates BEFORE any mutation.
    let mut prune_targets = Vec::new();
    if query.prune && !has_storage_declarations {
        warnings.push(
            "prune ignored: batch contains no DeploymentManifest or StorageProfile declarations"
                .to_string(),
        );
    }
    if query.prune && has_storage_declarations {
        for existing in &existing_profiles {
            if existing.tenant_id.is_some() {
                continue;
            }
            let norm_id = existing.id.trim().to_ascii_lowercase();
            if submitted_ids.contains(&norm_id) || norm_id == "local" {
                continue;
            }
            let active_count = state
                .metadata
                .count_active_videos_by_storage(&norm_id)
                .await?;
            if active_count > 0 && !query.force_prune {
                if query.dry_run {
                    warnings.push(format!(
                        "prune of global storage profile '{norm_id}' would conflict ({active_count} active non-deleted video(s); pass force_prune=true to force)"
                    ));
                } else {
                    return Err(ApiError(CoreError::Conflict(format!(
                        "cannot prune storage profile '{norm_id}' referenced by {active_count} active non-deleted video(s); pass force_prune=true to force"
                    ))));
                }
            }
            prune_targets.push(norm_id);
        }
    }

    let existing_quotas = state.metadata.list_tenant_quotas().await?;
    let existing_quotas_by_tid: HashMap<String, TenantQuotaPolicy> = existing_quotas
        .iter()
        .map(|q| (q.tenant_id.clone(), q.clone()))
        .collect();

    // 3. Compute proposed runtime policy, redacted YAML stream, and diff summary.
    let current_policy = load_effective_runtime_policy(&state).await?;
    let mut next_policy = current_policy.clone();
    let mut policy_changed = false;
    let mut last_deployment: Option<&PlatformManifestV1> = None;
    let mut last_runtime: Option<&stream_core::RuntimePolicyResource> = None;
    let mut redacted_docs = Vec::with_capacity(resources.len());

    for resource in &resources {
        match resource {
            ManifestResource::Deployment(m) => {
                next_policy = policy_from_deployment_manifest(&next_policy, m);
                collect_edge_signing_config_warnings(
                    &state,
                    m.spec.edge_delivery.edge_signing_mode.as_deref(),
                    &mut warnings,
                );
                collect_playback_plane_warnings(m.spec.playback_plane.as_ref(), &mut warnings);
                policy_changed = true;
                last_deployment = Some(m.as_ref());
            }
            ManifestResource::RuntimePolicy(rp) => {
                last_runtime = Some(rp.as_ref());
                let mut next_media = rp.spec.media_defaults.clone();
                if rp.spec.distributed_transcode.is_none()
                    && !next_media.distributed_chunking
                    && next_media.distributed_split_min_secs == 300
                {
                    next_media.distributed_chunking = next_policy.media.distributed_chunking;
                    next_media.distributed_split_min_secs =
                        next_policy.media.distributed_split_min_secs;
                }
                if rp.api_version.trim() == MANIFEST_API_VERSION && next_media.max_fps.is_none() {
                    next_media.max_fps = next_policy.media.max_fps;
                }
                if let Some(ref dt) = rp.spec.distributed_transcode {
                    if let Some(enabled) = dt.enabled {
                        next_media.distributed_chunking = enabled;
                    }
                    if let Some(split_min_secs) = dt.split_min_secs {
                        next_media.distributed_split_min_secs = split_min_secs;
                    }
                }
                let prev_cookie_enabled = next_policy.abr_player.cookie_enabled;
                next_policy.media = next_media;
                next_policy.auth = rp.spec.auth_idp.clone();
                next_policy.abr_player = rp.spec.abr_player.clone();
                if rp.api_version.trim() == MANIFEST_API_VERSION
                    && rp.spec.playback_plane.is_none()
                    && next_policy.abr_player.cookie_enabled
                {
                    next_policy.abr_player.cookie_enabled = prev_cookie_enabled;
                }
                next_policy.retention = rp.spec.retention.clone();
                next_policy.security = rp.spec.security.clone();
                next_policy.observability = rp.spec.observability.clone();
                next_policy.edge_delivery = rp.spec.edge_delivery.clone();
                if let Some(ref pp) = rp.spec.playback_plane {
                    if let Some(auth_mode) = pp.auth_mode {
                        next_policy.auth.mode = auth_mode.as_str().to_string();
                    }
                    if let Some(cookie_enabled) = pp.cookie_enabled {
                        next_policy.abr_player.cookie_enabled = cookie_enabled;
                    }
                    if let Some(suppress) = pp.suppress_unsigned_direct_urls {
                        next_policy.abr_player.direct_segment_uris = !suppress;
                    }
                }
                collect_edge_signing_config_warnings(
                    &state,
                    rp.spec.edge_delivery.edge_signing_mode.as_deref(),
                    &mut warnings,
                );
                collect_playback_plane_warnings(rp.spec.playback_plane.as_ref(), &mut warnings);
                policy_changed = true;
            }
            ManifestResource::DispatchPolicy(dp) => {
                next_policy.dispatch = dp.spec.redacted();
                policy_changed = true;
            }
            ManifestResource::StorageProfile(_) | ManifestResource::TenantQuota(_) => {}
        }
        redacted_docs.push(resource.redacted().to_yaml()?);
    }

    let redacted_yaml = redacted_docs.join("---\n");
    let reconciled_ids: Vec<String> = all_profiles
        .iter()
        .map(|p| p.id.trim().to_ascii_lowercase())
        .collect();
    let reconciled_quota_ids: Vec<String> = all_quotas
        .iter()
        .filter_map(|q| validate_tenant_quota_id(&q.tenant_id).ok())
        .collect();
    let changed_quota_ids: Vec<String> = all_quotas
        .iter()
        .filter(|q| tenant_quota_differs(q, &existing_quotas_by_tid))
        .filter_map(|q| validate_tenant_quota_id(&q.tenant_id).ok())
        .collect();
    let current_default_loc = state.storage_resolver.default_upload_location();
    let changed_profile_ids: Vec<String> = all_profiles
        .iter()
        .filter(|p| storage_profile_differs(p, &existing_by_id, &current_default_loc))
        .map(|p| p.id.trim().to_ascii_lowercase())
        .collect();
    let mut diff_summary = compute_batch_diff_items(
        &current_policy,
        &next_policy,
        policy_changed,
        &changed_profile_ids,
        &prune_targets,
        &changed_quota_ids,
    );
    if let Some(deployment) = last_deployment {
        let current_manifest = build_effective_redacted_manifest(&state).await?;
        for item in compute_manifest_diff(&current_manifest, &deployment.redacted()) {
            if item != NO_EFFECTIVE_CHANGES_MSG && !diff_summary.contains(&item) {
                diff_summary.push(item);
            }
        }
    }
    if diff_summary.is_empty() {
        diff_summary.push(NO_EFFECTIVE_CHANGES_MSG.to_string());
    }

    let restart_required_fields =
        detect_restart_required_fields(&state, last_deployment, last_runtime);

    if query.dry_run {
        return Ok(Json(ManifestBatchResponse {
            dry_run: true,
            applied_resources: resources.len(),
            storage_profiles_reconciled: reconciled_ids,
            storage_profiles_pruned: prune_targets,
            tenant_quotas_reconciled: reconciled_quota_ids,
            runtime_policy: policy_changed.then_some(next_policy.redacted()),
            revision: None,
            warnings,
            diff_summary,
            redacted_yaml,
            restart_required: !restart_required_fields.is_empty(),
            restart_required_fields,
        }));
    }

    // 4. Execute mutations with compensation rollback on mid-apply failure.
    let prior_profiles: HashMap<String, StorageProfileRecord> = state
        .metadata
        .list_storage_profiles()
        .await?
        .into_iter()
        .map(|rec| (rec.id.trim().to_ascii_lowercase(), rec))
        .collect();
    let prior_default_target = state.storage_resolver.default_upload_location();
    let prior_runtime_policy = state.metadata.get_runtime_policy().await?;
    let prior_auth_policy_state = state.metadata.get_auth_policy_state().await?;
    let actor = scope
        .subject
        .clone()
        .or_else(|| scope.tenant_id.clone())
        .or_else(|| Some("admin".to_string()));

    let mutation_res = execute_batch_mutations(
        &state,
        &scope,
        BatchMutationPlan {
            all_profiles: &all_profiles,
            prune_targets: &prune_targets,
            all_quotas: &all_quotas,
            next_policy: policy_changed.then_some(&next_policy),
            last_deployment,
            actor,
        },
    )
    .await;

    let (saved_policy, saved_revision, persisted_events) = match mutation_res {
        Ok(res) => res,
        Err(err) => {
            compensate_batch_step4(
                &state,
                &prior_profiles,
                &reconciled_ids,
                &prune_targets,
                &prior_default_target,
                prior_runtime_policy.as_ref(),
                prior_auth_policy_state.as_ref(),
                &existing_quotas,
                &reconciled_quota_ids,
            )
            .await;
            return Err(err);
        }
    };
    if let Some(ref events) = persisted_events {
        broadcast_persisted_policy_events(&state, events).await;
    }

    let revision_summary = saved_revision.map(Into::into);
    let target_id_str = revision_summary
        .as_ref()
        .map(|r: &ManifestRevisionSummary| r.version.to_string())
        .or_else(|| saved_policy.as_ref().map(|p| p.version.to_string()));

    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "manifest.batch_apply",
            target_type: "manifest_batch",
            target_id: target_id_str.as_deref(),
            outcome: "ok",
            metadata: serde_json::json!({
                "applied_resources": resources.len(),
                "storage_profiles_reconciled": reconciled_ids,
                "storage_profiles_pruned": prune_targets,
                "tenant_quotas_reconciled": reconciled_quota_ids,
                "runtime_policy_version": saved_policy.as_ref().map(|p| p.version),
                "warnings": warnings,
                "restart_required_fields": restart_required_fields,
            }),
        },
    )
    .await;

    Ok(Json(ManifestBatchResponse {
        dry_run: false,
        applied_resources: resources.len(),
        storage_profiles_reconciled: reconciled_ids,
        storage_profiles_pruned: prune_targets,
        tenant_quotas_reconciled: reconciled_quota_ids,
        runtime_policy: saved_policy,
        revision: revision_summary,
        warnings,
        diff_summary,
        redacted_yaml,
        restart_required: !restart_required_fields.is_empty(),
        restart_required_fields,
    }))
    })
    .await
}

/// `POST /v1/admin/manifest/rollback/{version}` promotes a previously applied revision to active.
pub async fn rollback_manifest(
    State(state): State<AppState>,
    AxumPath(version): AxumPath<i64>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<ManifestApplyResponse>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "rollback platform manifest")?;

    with_manifest_mutation_lock(&state, true, || async {
        let current = build_effective_redacted_manifest(&state).await?;
        let target = state
            .metadata
            .get_deployment_manifest(version)
            .await?
            .ok_or_else(|| {
                ApiError(CoreError::NotFound(format!(
                    "deployment manifest version {version}"
                )))
            })?;
        let target_manifest = PlatformManifestV1::parse_yaml_or_json(&target.manifest_yaml)?;
        let profile_refs: Vec<&StorageProfileManifestSpec> =
            target_manifest.spec.storage_profiles.iter().collect();
        preflight_storage_profiles(&state, &profile_refs, false).await?;

        let prior_profiles: HashMap<String, StorageProfileRecord> = state
            .metadata
            .list_storage_profiles()
            .await?
            .into_iter()
            .map(|rec| (rec.id.trim().to_ascii_lowercase(), rec))
            .collect();
        let prior_default_target = state.storage_resolver.default_upload_location();
        let prior_runtime_policy = state.metadata.get_runtime_policy().await?;
        let prior_auth_policy_state = state.metadata.get_auth_policy_state().await?;
        let prior_quotas = state.metadata.list_tenant_quotas().await?;
        let current_active_deployment = state.metadata.get_active_deployment_manifest().await?;
        let current_managed_tids: HashSet<String> = current_active_deployment
            .as_ref()
            .and_then(|rec| PlatformManifestV1::parse_yaml_or_json(&rec.manifest_yaml).ok())
            .and_then(|m| m.spec.quotas)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|q| validate_tenant_quota_id(&q.tenant_id).ok())
            .collect();

        let reconciled_ids: Vec<String> = target_manifest
            .spec
            .storage_profiles
            .iter()
            .map(|p| p.id.trim().to_ascii_lowercase())
            .collect();
        let target_quota_tids: Vec<String> = target_manifest
            .spec
            .quotas
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .filter_map(|q| validate_tenant_quota_id(&q.tenant_id).ok())
            .collect();
        let keep_tids: HashSet<String> = target_quota_tids.iter().cloned().collect();
        let delete_tids: Vec<String> = if target_manifest.spec.quotas.is_some() {
            current_managed_tids
                .into_iter()
                .filter(|tid| !keep_tids.contains(tid))
                .collect()
        } else {
            Vec::new()
        };
        let mut touched_quota_ids = target_quota_tids.clone();
        for tid in &delete_tids {
            if !touched_quota_ids.contains(tid) {
                touched_quota_ids.push(tid.clone());
            }
        }

        let current_policy = load_effective_runtime_policy(&state).await?;
        let next_policy = policy_from_deployment_manifest(&current_policy, &target_manifest);
        let actor = scope.subject.clone().or_else(|| Some("admin".to_string()));
        let restart_required_fields =
            detect_restart_required_fields(&state, Some(&target_manifest), None);

        let rollback_res: Result<(DeploymentManifestRecord, PersistedPolicyEvents), ApiError> =
            async {
                reconcile_manifest_profiles(&state, &target_manifest).await?;
                let has_global_default = target_manifest
                    .spec
                    .storage_profiles
                    .iter()
                    .any(|p| p.tenant_id.is_none() && p.enabled && p.is_default_upload);
                if !has_global_default {
                    let default_backend = state.storage_resolver.status().default_backend;
                    if state.storage_resolver.default_upload_location() != default_backend {
                        state
                            .storage_resolver
                            .set_active_upload_target(&default_backend)
                            .await?;
                    }
                }
                state.storage_resolver.sync_from_store().await?;

                if let Some(ref target_quotas) = target_manifest.spec.quotas {
                    reconcile_tenant_quotas_slice(&state, target_quotas).await?;
                    for tid in &delete_tids {
                        state.metadata.delete_tenant_quota(tid).await?;
                    }
                }

                let persisted_policy = persist_runtime_policy_only(&state, &next_policy).await?;
                let saved = state
                    .metadata
                    .rollback_deployment_manifest(version, actor.as_deref())
                    .await?;
                Ok((saved, persisted_policy))
            }
            .await;

        let (saved, persisted_policy) = match rollback_res {
            Ok(res) => res,
            Err(err) => {
                compensate_batch_step4(
                    &state,
                    &prior_profiles,
                    &reconciled_ids,
                    &[],
                    &prior_default_target,
                    prior_runtime_policy.as_ref(),
                    prior_auth_policy_state.as_ref(),
                    &prior_quotas,
                    &touched_quota_ids,
                )
                .await;
                return Err(err);
            }
        };
        broadcast_persisted_policy_events(&state, &persisted_policy).await;
        let parsed = PlatformManifestV1::parse_yaml_or_json(&saved.manifest_yaml)?;
        let diff_summary = compute_manifest_diff(&current, &parsed);
        let version_str = saved.version.to_string();

        record_control_audit_event(
            &state,
            &headers,
            &scope,
            AuditRecordInput {
                action: "manifest.rollback",
                target_type: "deployment_manifest",
                target_id: Some(&version_str),
                outcome: "ok",
                metadata: serde_json::json!({
                    "rolled_back_to_version": version,
                    "new_version": saved.version,
                    "restart_required_fields": restart_required_fields,
                }),
            },
        )
        .await;

        Ok(Json(ManifestApplyResponse {
            revision: saved.clone().into(),
            manifest: parsed,
            redacted_yaml: saved.manifest_yaml,
            diff_summary,
            restart_required: !restart_required_fields.is_empty(),
            restart_required_fields,
        }))
    })
    .await
}

fn parse_manifest_payload(raw_body: &str) -> Result<PlatformManifestV1, ApiError> {
    let trimmed = raw_body.trim();
    if trimmed.is_empty() {
        return Err(ApiError(CoreError::Validation(
            "manifest request body must not be empty".into(),
        )));
    }
    if let Ok(ManifestInputBody::Wrapped { manifest }) =
        serde_json::from_str::<ManifestInputBody>(trimmed)
    {
        return Ok(PlatformManifestV1::parse_yaml_or_json(&manifest)?);
    }
    Ok(PlatformManifestV1::parse_yaml_or_json(trimmed)?)
}

pub(super) struct PersistedPolicyEvents {
    pub(super) saved_runtime: RuntimePolicySnapshot,
    pub(super) auth_policy_version: Option<i64>,
}

async fn with_manifest_mutation_lock<T, Fut>(
    state: &AppState,
    locked: bool,
    op: impl FnOnce() -> Fut,
) -> Result<T, ApiError>
where
    Fut: std::future::Future<Output = Result<T, ApiError>>,
{
    if !locked {
        return op().await;
    }
    let _inproc_guard = state.idempotency_locks.lock("__manifest__", "apply").await;
    let leader_guard = acquire_manifest_leader_lock(state).await?;
    let res = op().await;
    leader_guard.release().await;
    res
}

async fn acquire_manifest_leader_lock(
    state: &AppState,
) -> Result<Box<dyn MaintenanceLockGuard>, ApiError> {
    state
        .metadata
        .try_acquire_maintenance_leader(MANIFEST_APPLY_LOCK_KEY)
        .await?
        .ok_or_else(|| {
            ApiError(CoreError::Conflict(
                "another manifest apply or rollback is currently in progress".into(),
            ))
        })
}

pub(super) async fn persist_runtime_policy_only(
    state: &AppState,
    policy: &RuntimePolicySnapshot,
) -> Result<PersistedPolicyEvents, ApiError> {
    let prev_auth = state.runtime_policy.get().await.auth;
    let auth_policy_version =
        if state.dynamic_auth().is_some() && !auth_spec_equivalent(&policy.auth, &prev_auth) {
            Some(
                super::super::auth_admin::persist_auth_policy_from_manifest(state, &policy.auth)
                    .await?,
            )
        } else {
            None
        };
    let saved = state.metadata.upsert_runtime_policy(policy).await?;
    state.runtime_policy.set(saved.clone()).await;
    state.manifest_cache.invalidate_all();
    Ok(PersistedPolicyEvents {
        saved_runtime: saved,
        auth_policy_version,
    })
}

async fn broadcast_persisted_policy_events(state: &AppState, events: &PersistedPolicyEvents) {
    if let Some(auth_version) = events.auth_policy_version {
        let _ = state
            .control_bus
            .publish(ClusterEvent::AuthPolicyChanged {
                version: auth_version,
            })
            .await;
    }
    let _ = state
        .control_bus
        .publish(ClusterEvent::RuntimePolicyChanged {
            version: events.saved_runtime.version,
        })
        .await;
}

pub(super) async fn persist_redacted_revision(
    state: &AppState,
    manifest: &PlatformManifestV1,
    applied_by: Option<String>,
    _status: &str,
) -> Result<DeploymentManifestRecord, ApiError> {
    let redacted = manifest.redacted();
    let yaml = redacted.to_yaml()?;
    let checksum = redacted.canonical_sha256()?;
    Ok(state
        .metadata
        .save_deployment_manifest(&checksum, &yaml, applied_by.as_deref())
        .await?)
}
