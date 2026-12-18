//! Declarative Pluggable-Box Control-Plane Manifest endpoints (`/v1/admin/manifest*`).
//!
//! Enforces DRY, strict admin authorization, secret redaction (`secret://profile/<id>`),
//! zero-mutation dry-run validation, atomic DB revisions, and immutable rollback history.

use std::collections::{HashMap, HashSet};

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use stream_core::{
    manifest::normalize_profile_delivery_options, parse_manifest_stream,
    validate_manifest_stream_with_options, validate_storage_profiles, validate_tenant_quota_id,
    validate_tenant_quotas_batch, AuthMode, AuthPolicyState, ClusterEvent, CoreError,
    DeploymentManifestRecord, JobQueueAttachmentSpec, MaintenanceLockGuard, ManifestDryRunReport,
    ManifestMetadata, ManifestResource, MetadataStoreAttachmentSpec, PlatformManifestSpec,
    PlatformManifestV1, PlaybackPlaneSpec, RuntimePolicySnapshot, SecretsKmsAttachmentSpec,
    StorageProfileInput, StorageProfileManifestSpec, StorageProfileRecord, StorageProfileRegistry,
    StorageProfileSettingsPatch, TenantQuotaPolicy, TenantQuotaSpec, TenantScope,
    MANIFEST_API_VERSION, MANIFEST_KIND,
};

const MANIFEST_APPLY_LOCK_KEY: i64 = 0x5653_534d_414e_4946;

use crate::error::ApiError;
use crate::state::{
    authorize_admin_or_request, record_control_audit_event, require_admin_access, AuditRecordInput,
};
use crate::AppState;

/// Query options for `GET /v1/admin/manifest`.
#[derive(Debug, Default, Deserialize)]
pub struct ManifestExportQuery {
    pub format: Option<String>,
}

/// Query options for `POST /v1/admin/manifests/batch`.
#[derive(Debug, Default, Deserialize)]
pub struct ManifestBatchQuery {
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub prune: bool,
    #[serde(default)]
    pub force_prune: bool,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

/// Response returned by `POST /v1/admin/manifests/batch`.
#[derive(Debug, Serialize)]
pub struct ManifestBatchResponse {
    pub dry_run: bool,
    pub applied_resources: usize,
    pub storage_profiles_reconciled: Vec<String>,
    pub storage_profiles_pruned: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tenant_quotas_reconciled: Vec<String>,
    pub runtime_policy: Option<RuntimePolicySnapshot>,
    pub revision: Option<ManifestRevisionSummary>,
    pub warnings: Vec<String>,
    pub diff_summary: Vec<String>,
    pub redacted_yaml: String,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restart_required_fields: Vec<String>,
}

/// Body accepted by `POST /v1/admin/manifest/dry-run` and `POST /v1/admin/manifest/apply`.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum ManifestInputBody {
    Wrapped { manifest: String },
    Structured(Box<PlatformManifestV1>),
}

/// Summary metadata returned for manifest revisions and apply operations.
#[derive(Debug, Serialize)]
pub struct ManifestRevisionSummary {
    pub version: i64,
    pub checksum_sha256: String,
    pub applied_by: Option<String>,
    pub applied_at: String,
    pub status: String,
}

#[derive(Debug, Serialize)]
pub struct ManifestApplyResponse {
    pub revision: ManifestRevisionSummary,
    pub manifest: PlatformManifestV1,
    pub redacted_yaml: String,
    pub diff_summary: Vec<String>,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restart_required_fields: Vec<String>,
}

impl From<DeploymentManifestRecord> for ManifestRevisionSummary {
    fn from(r: DeploymentManifestRecord) -> Self {
        Self {
            version: r.version,
            checksum_sha256: r.checksum_sha256,
            applied_by: r.applied_by,
            applied_at: r.applied_at.to_rfc3339(),
            status: r.status,
        }
    }
}

/// Registers `/v1/admin/manifest*` and `/v1/admin/runtime-policy` routes.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/manifest", get(get_active_manifest))
        .route("/v1/admin/manifest/revisions", get(list_revisions))
        .route("/v1/admin/manifest/dry-run", post(dry_run_manifest))
        .route("/v1/admin/manifest/apply", post(apply_manifest))
        .route("/v1/admin/manifests/batch", post(batch_manifests))
        .route(
            "/v1/admin/manifest/rollback/{version}",
            post(rollback_manifest),
        )
        .route("/v1/admin/runtime-policy", get(get_runtime_policy))
}

/// `GET /v1/admin/manifest` exports the currently active platform manifest (with all secrets redacted).
pub async fn get_active_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ManifestExportQuery>,
) -> Result<Response, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "export platform manifest")?;

    let active = build_effective_redacted_manifest(&state).await?;
    let wants_json = query
        .format
        .as_deref()
        .is_some_and(|f| f.eq_ignore_ascii_case("json"))
        || headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|a| a.contains("application/json") && !a.contains("yaml"));

    if wants_json {
        return Ok((StatusCode::OK, Json(active)).into_response());
    }
    let yaml = active.to_yaml()?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/yaml; charset=utf-8")],
        yaml,
    )
        .into_response())
}

/// `GET /v1/admin/manifest/revisions` lists immutable platform manifest revision history.
pub async fn list_revisions(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<Vec<ManifestRevisionSummary>>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "list platform manifest revisions")?;

    let records = state.metadata.list_deployment_manifests(50).await?;
    Ok(Json(records.into_iter().map(Into::into).collect()))
}

/// `POST /v1/admin/manifest/dry-run` validates and diffs a proposed manifest without mutating state.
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

/// `GET /v1/admin/runtime-policy` returns the active hot-reloadable runtime policy snapshot.
pub async fn get_runtime_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<RuntimePolicySnapshot>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "read runtime policy")?;

    let snapshot = load_effective_runtime_policy(&state).await?;
    Ok(Json(snapshot.redacted()))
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

async fn export_live_storage_profiles(state: &AppState) -> Option<Vec<StorageProfileManifestSpec>> {
    let reg = state.storage_resolver.as_profile_registry()?;
    let admin_scope = TenantScope {
        tenant_id: None,
        subject: Some("manifest-export".into()),
        roles: vec!["admin".into()],
    };
    let profiles = reg.list_profiles(&admin_scope, false).await.ok()?;
    Some(
        profiles
            .into_iter()
            .map(|p| StorageProfileManifestSpec {
                id: p.id.clone(),
                tenant_id: p.tenant_id,
                provider: p.provider,
                bucket: p.bucket,
                endpoint: p.endpoint,
                region: p.region,
                account_id: None,
                public_base_url: p.public_base_url,
                upload_mode: p.upload_mode,
                signed_url_ttl_secs: p.signed_url_ttl_secs,
                delete_raw_after_ready: p.delete_raw_after_ready,
                is_default_upload: p.is_default_upload,
                enabled: p.enabled,
                edge_delivery: p.edge_delivery,
                secret_ref: Some(format!("secret://profile/{}", p.id)),
                access_key_id: None,
                secret_access_key: None,
            })
            .collect(),
    )
}

async fn build_effective_redacted_manifest(
    state: &AppState,
) -> Result<PlatformManifestV1, ApiError> {
    let policy = load_effective_runtime_policy(state).await?;
    let live_profiles = export_live_storage_profiles(state).await;
    let live_quotas = state.metadata.list_tenant_quotas().await?;
    let exported_quotas = if live_quotas.is_empty() {
        None
    } else {
        Some(live_quotas.iter().map(TenantQuotaSpec::from).collect())
    };

    if let Some(active) = state.metadata.get_active_deployment_manifest().await? {
        if let Ok(mut parsed) = PlatformManifestV1::parse_yaml_or_json(&active.manifest_yaml) {
            parsed.spec.compute = policy.dispatch.redacted();
            parsed.spec.auth_idp = policy.auth.clone();
            parsed.spec.media_defaults = policy.media.clone();
            parsed.spec.abr_player = policy.abr_player.clone();
            parsed.spec.retention = policy.retention.clone();
            parsed.spec.security = policy.security.clone();
            parsed.spec.observability = policy.observability.clone();
            parsed.spec.edge_delivery = policy.edge_delivery.clone();
            if let Some(profiles) = live_profiles {
                parsed.spec.storage_profiles = profiles;
            }
            if exported_quotas.is_some() {
                parsed.spec.quotas = exported_quotas;
            }
            if let Some(ref mut dt) = parsed.spec.distributed_transcode {
                dt.enabled = Some(policy.media.distributed_chunking);
                dt.split_min_secs = Some(policy.media.distributed_split_min_secs);
            }
            if let Some(ref mut pp) = parsed.spec.playback_plane {
                if let Ok(mode) = policy.auth.mode.trim().parse::<AuthMode>() {
                    pp.auth_mode = Some(mode);
                }
                if pp.cookie_enabled.is_some() {
                    pp.cookie_enabled = Some(policy.abr_player.cookie_enabled);
                }
                if pp.suppress_unsigned_direct_urls.is_some() {
                    pp.suppress_unsigned_direct_urls = Some(!policy.abr_player.direct_segment_uris);
                }
            }
            return Ok(parsed.redacted());
        }
    }

    let storage_profiles = live_profiles.unwrap_or_default();
    let db_provider = if state
        .config
        .database
        .url
        .trim()
        .to_ascii_lowercase()
        .starts_with("postgres")
    {
        "postgres"
    } else {
        "sqlite"
    };
    let mut dispatch = policy.dispatch.redacted();
    if dispatch.topology.trim().is_empty() {
        dispatch.topology = state.config.server.mode.as_str().to_string();
    }
    let manifest = PlatformManifestV1 {
        api_version: MANIFEST_API_VERSION.to_string(),
        kind: MANIFEST_KIND.to_string(),
        metadata: ManifestMetadata {
            name: "runtime-derived".to_string(),
            environment: Some("live".to_string()),
            ..Default::default()
        },
        spec: PlatformManifestSpec {
            compute: dispatch,
            metadata_store: MetadataStoreAttachmentSpec {
                provider: db_provider.to_string(),
                max_connections: state.config.database.max_connections,
                read_replica_url_secret: None,
            },
            job_queue: JobQueueAttachmentSpec {
                provider: "sql_poll".to_string(),
                ..Default::default()
            },
            secrets_kms: SecretsKmsAttachmentSpec::default(),
            storage_profiles,
            auth_idp: policy.auth,
            media_defaults: policy.media,
            retention: policy.retention,
            abr_player: policy.abr_player,
            security: policy.security,
            observability: policy.observability,
            edge_delivery: policy.edge_delivery,
            playback_plane: None,
            distributed_transcode: None,
            quotas: exported_quotas,
        },
    };
    Ok(manifest.redacted())
}

async fn load_effective_runtime_policy(
    state: &AppState,
) -> Result<RuntimePolicySnapshot, ApiError> {
    if let Some(persisted) = state.metadata.get_runtime_policy().await? {
        state.runtime_policy.set(persisted.clone()).await;
        return Ok(persisted);
    }
    Ok(state.runtime_policy.get().await)
}

fn policy_from_deployment_manifest(
    current: &RuntimePolicySnapshot,
    manifest: &PlatformManifestV1,
) -> RuntimePolicySnapshot {
    let mut next = current.clone();
    let mut next_media = manifest.spec.media_defaults.clone();
    if manifest.spec.distributed_transcode.is_none()
        && !next_media.distributed_chunking
        && next_media.distributed_split_min_secs == 300
    {
        next_media.distributed_chunking = current.media.distributed_chunking;
        next_media.distributed_split_min_secs = current.media.distributed_split_min_secs;
    }
    if manifest.api_version.trim() == MANIFEST_API_VERSION && next_media.max_fps.is_none() {
        next_media.max_fps = current.media.max_fps;
    }
    if let Some(ref dt) = manifest.spec.distributed_transcode {
        if let Some(enabled) = dt.enabled {
            next_media.distributed_chunking = enabled;
        }
        if let Some(split_min_secs) = dt.split_min_secs {
            next_media.distributed_split_min_secs = split_min_secs;
        }
    }
    next.media = next_media;
    next.auth = manifest.spec.auth_idp.clone();
    next.dispatch = manifest.spec.compute.redacted();
    next.abr_player = manifest.spec.abr_player.clone();
    if manifest.api_version.trim() == MANIFEST_API_VERSION
        && manifest.spec.playback_plane.is_none()
        && next.abr_player.cookie_enabled
    {
        next.abr_player.cookie_enabled = current.abr_player.cookie_enabled;
    }
    next.retention = manifest.spec.retention.clone();
    next.security = manifest.spec.security.clone();
    next.observability = manifest.spec.observability.clone();
    next.edge_delivery = manifest.spec.edge_delivery.clone();
    if let Some(ref pp) = manifest.spec.playback_plane {
        if let Some(auth_mode) = pp.auth_mode {
            next.auth.mode = auth_mode.as_str().to_string();
        }
        if let Some(cookie_enabled) = pp.cookie_enabled {
            next.abr_player.cookie_enabled = cookie_enabled;
        }
        if let Some(suppress) = pp.suppress_unsigned_direct_urls {
            next.abr_player.direct_segment_uris = !suppress;
        }
    }
    next
}

fn collect_playback_plane_warnings(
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

fn collect_edge_signing_config_warnings(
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

fn auth_spec_equivalent(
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

struct PersistedPolicyEvents {
    saved_runtime: RuntimePolicySnapshot,
    auth_policy_version: Option<i64>,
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

async fn persist_runtime_policy_only(
    state: &AppState,
    policy: &RuntimePolicySnapshot,
) -> Result<PersistedPolicyEvents, ApiError> {
    let prev_auth = state.runtime_policy.get().await.auth;
    let auth_policy_version =
        if state.dynamic_auth().is_some() && !auth_spec_equivalent(&policy.auth, &prev_auth) {
            Some(super::auth_admin::persist_auth_policy_from_manifest(state, &policy.auth).await?)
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

fn detect_restart_required_fields(
    state: &AppState,
    deployment: Option<&PlatformManifestV1>,
    runtime: Option<&stream_core::RuntimePolicyResource>,
) -> Vec<String> {
    let mut fields = Vec::new();
    let cfg = &state.config;
    if let Some(m) = deployment {
        let active_db = if cfg
            .database
            .url
            .trim()
            .to_ascii_lowercase()
            .starts_with("postgres")
        {
            "postgres"
        } else {
            "sqlite"
        };
        if !m
            .spec
            .metadata_store
            .provider
            .trim()
            .eq_ignore_ascii_case(active_db)
            || m.spec.metadata_store.max_connections != cfg.database.max_connections
        {
            fields.push("spec.metadata_store".to_string());
        }
        if !m
            .spec
            .job_queue
            .provider
            .trim()
            .eq_ignore_ascii_case(cfg.queue.backend.as_str())
        {
            fields.push("spec.job_queue.provider".to_string());
        }
        if !m
            .spec
            .secrets_kms
            .provider
            .trim()
            .eq_ignore_ascii_case(cfg.kms.provider.as_str())
        {
            fields.push("spec.secrets_kms.provider".to_string());
        }
        if m.spec.compute.topology.trim() != cfg.server.mode.as_str()
            && !m
                .spec
                .compute
                .topology
                .trim()
                .eq_ignore_ascii_case("embedded")
        {
            fields.push("spec.compute.topology".to_string());
        }
        if m.spec.observability.worker_metrics_listen_addr
            != cfg.observability.worker_metrics_listen_addr
        {
            fields.push("spec.observability.worker_metrics_listen_addr".to_string());
        }
        if let Some(ref pp) = m.spec.playback_plane {
            if pp.streams_rate_limit_rps.is_some() || pp.streams_rate_limit_burst.is_some() {
                fields.push("spec.playback_plane.streams_rate_limit".to_string());
            }
        }
    }
    if let Some(rp) = runtime {
        if rp.spec.observability.worker_metrics_listen_addr
            != cfg.observability.worker_metrics_listen_addr
        {
            fields.push("spec.observability.worker_metrics_listen_addr".to_string());
        }
        if let Some(ref pp) = rp.spec.playback_plane {
            if pp.streams_rate_limit_rps.is_some() || pp.streams_rate_limit_burst.is_some() {
                fields.push("spec.playback_plane.streams_rate_limit".to_string());
            }
        }
    }
    fields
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

async fn preflight_storage_profiles(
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

async fn reconcile_tenant_quotas(
    state: &AppState,
    quotas: &[TenantQuotaSpec],
) -> Result<(), ApiError> {
    let refs: Vec<&TenantQuotaSpec> = quotas.iter().collect();
    reconcile_tenant_quotas_refs(state, &refs).await
}

async fn reconcile_tenant_quotas_slice(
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

struct BatchMutationPlan<'a> {
    all_profiles: &'a [&'a StorageProfileManifestSpec],
    prune_targets: &'a [String],
    all_quotas: &'a [&'a TenantQuotaSpec],
    next_policy: Option<&'a RuntimePolicySnapshot>,
    last_deployment: Option<&'a PlatformManifestV1>,
    actor: Option<String>,
}

async fn execute_batch_mutations(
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
async fn compensate_batch_step4(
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
        let _ = super::auth_admin::sync_dynamic_auth_if_present(state).await;
        state.manifest_cache.invalidate_all();
        let _ = state
            .control_bus
            .publish(ClusterEvent::AuthPolicyChanged {
                version: saved_auth.version,
            })
            .await;
    }
}

async fn reconcile_manifest_profiles(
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

const NO_EFFECTIVE_CHANGES_MSG: &str = "no effective configuration changes";

fn storage_profile_differs(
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

fn tenant_quota_differs(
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

fn compute_batch_diff_items(
    current: &RuntimePolicySnapshot,
    next: &RuntimePolicySnapshot,
    policy_changed: bool,
    changed_profile_ids: &[String],
    prune_targets: &[String],
    changed_quota_ids: &[String],
) -> Vec<String> {
    let mut diffs = Vec::new();
    if !changed_profile_ids.is_empty() {
        diffs.push(format!(
            "storage_profiles changed: {}",
            changed_profile_ids.join(", ")
        ));
    }
    if !prune_targets.is_empty() {
        diffs.push(format!(
            "storage_profiles pruned: {}",
            prune_targets.join(", ")
        ));
    }
    if !changed_quota_ids.is_empty() {
        diffs.push(format!(
            "tenant_quotas changed: {}",
            changed_quota_ids.join(", ")
        ));
    }
    if policy_changed {
        if current.media != next.media {
            diffs.push("runtime_policy.media updated".to_string());
        }
        if current.auth != next.auth {
            diffs.push(format!(
                "runtime_policy.auth.mode: '{}' -> '{}'",
                current.auth.mode, next.auth.mode
            ));
        }
        if current.dispatch != next.dispatch {
            diffs.push(format!(
                "runtime_policy.dispatch: {}/{} -> {}/{}",
                current.dispatch.topology,
                current.dispatch.worker_executor,
                next.dispatch.topology,
                next.dispatch.worker_executor
            ));
        }
        if current.abr_player != next.abr_player {
            diffs.push("runtime_policy.abr_player updated".to_string());
        }
        if current.edge_delivery != next.edge_delivery {
            diffs.push("runtime_policy.edge_delivery updated".to_string());
        }
        if current.retention != next.retention {
            diffs.push("runtime_policy.retention updated".to_string());
        }
        if current.security != next.security {
            diffs.push("runtime_policy.security updated".to_string());
        }
        if current.observability != next.observability {
            diffs.push("runtime_policy.observability updated".to_string());
        }
    }
    diffs
}

async fn persist_redacted_revision(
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

fn compute_manifest_diff(current: &PlatformManifestV1, next: &PlatformManifestV1) -> Vec<String> {
    let mut diffs = Vec::new();
    if current.spec.compute != next.spec.compute {
        diffs.push(format!(
            "compute: {}/{} -> {}/{}",
            current.spec.compute.topology,
            current.spec.compute.worker_executor,
            next.spec.compute.topology,
            next.spec.compute.worker_executor,
        ));
    }
    if current.spec.storage_profiles != next.spec.storage_profiles {
        diffs.push(format!(
            "storage_profiles: {} -> {} profile(s)",
            current.spec.storage_profiles.len(),
            next.spec.storage_profiles.len()
        ));
    }
    if current.spec.auth_idp != next.spec.auth_idp {
        diffs.push(format!(
            "auth_idp.mode: '{}' -> '{}'",
            current.spec.auth_idp.mode, next.spec.auth_idp.mode
        ));
    }
    if current.spec.media_defaults != next.spec.media_defaults {
        diffs.push("media_defaults updated".to_string());
    }
    if next.spec.distributed_transcode.is_some()
        && current.spec.distributed_transcode != next.spec.distributed_transcode
    {
        diffs.push("distributed_transcode updated".to_string());
    }
    if next.spec.playback_plane.is_some() && current.spec.playback_plane != next.spec.playback_plane
    {
        diffs.push("playback_plane updated".to_string());
    }
    if let Some(ref next_quotas) = next.spec.quotas {
        if current.spec.quotas.as_ref() != Some(next_quotas) {
            diffs.push(format!("quotas: {} tenant rule(s)", next_quotas.len()));
        }
    }
    if diffs.is_empty() {
        diffs.push("no effective configuration changes".to_string());
    }
    diffs
}
