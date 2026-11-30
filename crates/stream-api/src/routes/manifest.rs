//! Declarative Pluggable-Box Control-Plane Manifest endpoints (`/v1/admin/manifest*`).
//!
//! Enforces DRY, strict admin authorization, secret redaction (`secret://profile/<id>`),
//! zero-mutation dry-run validation, atomic DB revisions, and immutable rollback history.

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use stream_core::{
    AuthIdpAttachmentSpec, ComputeAttachmentSpec, CoreError, DeploymentManifestRecord,
    JobQueueAttachmentSpec, ManifestDryRunReport, ManifestMetadata, MediaDefaultsSpec,
    MetadataStoreAttachmentSpec, PlatformManifestSpec, PlatformManifestV1,
    SecretsKmsAttachmentSpec, StorageProfileInput, StorageProfileManifestSpec,
    StorageProfileRegistry, StorageProfileSettingsPatch, TenantScope, MANIFEST_API_VERSION,
    MANIFEST_KIND,
};

use crate::error::ApiError;
use crate::state::{
    authorize_request, record_control_audit_event, require_admin_access, AuditRecordInput,
};
use crate::AppState;

/// Query options for `GET /v1/admin/manifest`.
#[derive(Debug, Default, Deserialize)]
pub struct ManifestExportQuery {
    pub format: Option<String>,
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

/// Registers `/v1/admin/manifest*` routes.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/manifest", get(get_active_manifest))
        .route("/v1/admin/manifest/revisions", get(list_revisions))
        .route("/v1/admin/manifest/dry-run", post(dry_run_manifest))
        .route("/v1/admin/manifest/apply", post(apply_manifest))
        .route(
            "/v1/admin/manifest/rollback/{version}",
            post(rollback_manifest),
        )
}

/// `GET /v1/admin/manifest` exports the currently active platform manifest (with all secrets redacted).
pub async fn get_active_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ManifestExportQuery>,
) -> Result<Response, ApiError> {
    let scope = authorize_request(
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
    let scope = authorize_request(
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
    let scope = authorize_request(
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

    let allow_priv = state.config.webhooks.allow_private_urls;
    let mut warnings = Vec::new();
    let mut errors = Vec::new();
    match parsed.validate(allow_priv) {
        Ok(mut w) => warnings.append(&mut w),
        Err(err) => errors.push(err.to_string()),
    }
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
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "apply platform manifest")?;

    let current = build_effective_redacted_manifest(&state).await?;
    let parsed = parse_manifest_payload(&body)?;
    let warnings = parsed.validate(state.config.webhooks.allow_private_urls)?;

    reconcile_manifest_profiles(&state, &parsed).await?;

    let actor = scope
        .subject
        .clone()
        .or_else(|| scope.tenant_id.clone())
        .or_else(|| Some("admin".to_string()));
    let saved = persist_redacted_revision(&state, &parsed, actor, "active").await?;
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
            }),
        },
    )
    .await;

    Ok(Json(ManifestApplyResponse {
        revision: saved.into(),
        manifest: redacted,
        redacted_yaml,
        diff_summary,
    }))
}

/// `POST /v1/admin/manifest/rollback/{version}` promotes a previously applied revision to active.
pub async fn rollback_manifest(
    State(state): State<AppState>,
    AxumPath(version): AxumPath<i64>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<ManifestApplyResponse>, ApiError> {
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "rollback platform manifest")?;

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

    let actor = scope.subject.clone().or_else(|| Some("admin".to_string()));
    let saved = state
        .metadata
        .rollback_deployment_manifest(version, actor.as_deref())
        .await?;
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
            }),
        },
    )
    .await;

    Ok(Json(ManifestApplyResponse {
        revision: saved.clone().into(),
        manifest: parsed,
        redacted_yaml: saved.manifest_yaml,
        diff_summary,
    }))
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

async fn build_effective_redacted_manifest(
    state: &AppState,
) -> Result<PlatformManifestV1, ApiError> {
    if let Some(active) = state.metadata.get_active_deployment_manifest().await? {
        if let Ok(parsed) = PlatformManifestV1::parse_yaml_or_json(&active.manifest_yaml) {
            return Ok(parsed.redacted());
        }
    }
    let admin_scope = TenantScope {
        tenant_id: None,
        subject: Some("manifest-export".into()),
        roles: vec!["admin".into()],
    };
    let storage_profiles = match state.storage_resolver.as_profile_registry() {
        Some(reg) => reg
            .list_profiles(&admin_scope, false)
            .await
            .unwrap_or_default()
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
                upload_mode: None,
                delete_raw_after_ready: p.delete_raw_after_ready,
                is_default_upload: p.is_default_upload,
                enabled: p.enabled,
                edge_delivery: None,
                secret_ref: Some(format!("secret://profile/{}", p.id)),
                access_key_id: None,
                secret_access_key: None,
            })
            .collect(),
        None => Vec::new(),
    };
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
    let manifest = PlatformManifestV1 {
        api_version: MANIFEST_API_VERSION.to_string(),
        kind: MANIFEST_KIND.to_string(),
        metadata: ManifestMetadata {
            name: "runtime-derived".to_string(),
            environment: Some("live".to_string()),
            ..Default::default()
        },
        spec: PlatformManifestSpec {
            compute: ComputeAttachmentSpec {
                topology: state.config.server.mode.as_str().to_string(),
                worker_executor: "embedded".to_string(),
                accel: state.config.transcoder.accel.as_str().to_string(),
                max_concurrent_jobs: state.config.transcoder.max_concurrent_jobs,
                min_free_staging_gb: state.config.transcoder.min_free_staging_bytes
                    / (1024 * 1024 * 1024),
                ..Default::default()
            },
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
            auth_idp: AuthIdpAttachmentSpec {
                mode: state.config.auth.mode.as_str().to_string(),
                issuer: state.config.auth.jwt_issuer.clone(),
                jwks_uri: state.config.auth.oidc_jwks_uri.clone(),
                audience: state.config.auth.jwt_audience.clone(),
                tenant_claim: state.config.auth.oidc_tenant_claim.clone(),
            },
            media_defaults: MediaDefaultsSpec {
                profiles: state.config.transcoder.profiles.clone(),
                remux_if_compatible: state.config.transcoder.remux_if_compatible,
                encryption_mode: state.config.transcoder.encryption_mode.clone(),
            },
        },
    };
    Ok(manifest.redacted())
}

async fn reconcile_manifest_profiles(
    state: &AppState,
    manifest: &PlatformManifestV1,
) -> Result<(), ApiError> {
    let Some(registry) = state.storage_resolver.as_profile_registry() else {
        return Ok(());
    };
    let registry_dyn: &dyn StorageProfileRegistry = registry;

    for prof in &manifest.spec.storage_profiles {
        let secret_opt = prof
            .secret_access_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if let Some(secret) = secret_opt {
            let access_key = prof.access_key_id.clone().unwrap_or_default();
            let input = StorageProfileInput {
                id: prof.id.clone(),
                tenant_id: prof.tenant_id.clone(),
                provider: prof.provider.clone(),
                account_id: prof.account_id.clone(),
                endpoint: prof.endpoint.clone().unwrap_or_default(),
                bucket: prof.bucket.clone().unwrap_or_default(),
                region: prof.region.clone().unwrap_or_default(),
                access_key_id: access_key,
                secret_access_key: secret.to_string(),
                public_base_url: prof.public_base_url.clone(),
                delete_raw_after_ready: prof.delete_raw_after_ready,
                is_default_upload: prof.is_default_upload,
                enabled: prof.enabled,
            };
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

        let patch = StorageProfileSettingsPatch {
            provider: Some(prof.provider.clone()),
            account_id: Some(prof.account_id.clone().unwrap_or_default()),
            endpoint: prof.endpoint.clone(),
            bucket: prof.bucket.clone(),
            region: prof.region.clone(),
            public_base_url: Some(prof.public_base_url.clone().unwrap_or_default()),
            delete_raw_after_ready: Some(prof.delete_raw_after_ready),
            is_default_upload: Some(prof.is_default_upload),
            enabled: Some(prof.enabled),
        };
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
    Ok(())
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
    if diffs.is_empty() {
        diffs.push("no effective configuration changes".to_string());
    }
    diffs
}
